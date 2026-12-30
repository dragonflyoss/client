/*
 *     Copyright 2026 The Dragonfly Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::Notify;

/// PieceNotifier notifies the waiters when an in-flight piece download completes
/// (finished, failed or its metadata deleted), so the waiters do not need to poll
/// the piece metadata on an interval.
///
/// The notifier is claimed just before the piece metadata is created when the
/// piece download starts, and removed (waking all its waiters) when the download
/// reaches a terminal state. The piece metadata remains the source of truth:
/// waiters must re-check it after being notified.
#[derive(Default)]
pub(crate) struct PieceNotifier {
    /// The notifiers of the in-flight pieces, keyed by the piece id.
    notifiers: Arc<DashMap<String, InFlightPiece>>,
}

#[derive(Default)]
struct InFlightPiece {
    notifier: Arc<Notify>,
    writes: usize,
    // The download ended, but outstanding writes still prevent a new claim.
    release_pending: bool,
}

/// Keeps a piece claimed until every blocking write using this lease has returned.
pub(crate) struct PieceWrite {
    notifiers: Arc<DashMap<String, InFlightPiece>>,
    piece_id: String,
}

impl Drop for PieceWrite {
    fn drop(&mut self) {
        if let Entry::Occupied(mut entry) = self.notifiers.entry(std::mem::take(&mut self.piece_id))
        {
            let piece = entry.get_mut();
            piece.writes -= 1;
            if piece.writes == 0 && piece.release_pending {
                entry.remove().notifier.notify_waiters();
            }
        }
    }
}

/// Claim is the result of claiming the download of a piece.
pub(crate) enum Claim {
    /// The caller inserted the notifier and is the sole downloader of the piece.
    Owner,

    /// Another download of the piece is already in flight. The caller should
    /// wait on its notifier and re-check the piece metadata.
    InFlight(Arc<Notify>),
}

/// PieceNotifier notifies the waiters when an in-flight piece download completes
/// (finished, failed or its metadata deleted), so the waiters do not need to poll
/// the piece metadata on an interval.
impl PieceNotifier {
    /// Atomically claims the download of the piece when its download starts.
    /// Exactly one of the concurrent claimers becomes the owner; the others get
    /// the owner's notifier to wait on, so the same piece is never downloaded
    /// twice concurrently.
    pub(crate) fn claim(&self, piece_id: &str) -> Claim {
        match self.notifiers.entry(piece_id.to_string()) {
            Entry::Occupied(entry) => Claim::InFlight(entry.get().notifier.clone()),
            Entry::Vacant(entry) => {
                entry.insert(InFlightPiece::default());
                Claim::Owner
            }
        }
    }

    /// Returns the notifier of the in-flight piece, or `None` if the piece is not
    /// being downloaded by this process.
    pub(crate) fn get(&self, piece_id: &str) -> Option<Arc<Notify>> {
        self.notifiers
            .get(piece_id)
            .map(|piece| piece.notifier.clone())
    }

    pub(crate) fn hold_write(&self, piece_id: &str) -> Option<Arc<PieceWrite>> {
        let mut piece = self.notifiers.get_mut(piece_id)?;
        piece.writes += 1;
        Some(Arc::new(PieceWrite {
            notifiers: self.notifiers.clone(),
            piece_id: piece_id.to_owned(),
        }))
    }

    /// Removes the notifier of the piece and wakes all its waiters when the piece
    /// download completes and its writes have stopped.
    pub(crate) fn remove_and_notify(&self, piece_id: &str) {
        if let Entry::Occupied(mut entry) = self.notifiers.entry(piece_id.to_owned()) {
            if entry.get().writes == 0 {
                entry.remove().notifier.notify_waiters();
            } else {
                entry.get_mut().release_pending = true;
            }
        }
    }

    /// Runs stale metadata cleanup only while a new claim is excluded.
    pub(crate) fn if_unclaimed<T>(&self, piece_id: &str, cleanup: impl FnOnce() -> T) -> Option<T> {
        match self.notifiers.entry(piece_id.to_owned()) {
            Entry::Occupied(_) => None,
            Entry::Vacant(_entry) => Some(cleanup()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn claim_elects_one_owner_and_remove_wakes_waiters() {
        let piece_notifier = PieceNotifier::default();
        let piece_id = "d3add1f66b0d0b8083f14479d6e181ec9e2b34cf07d4a1a2ee2fcf51d3a3f14a-0";
        assert!(piece_notifier.get(piece_id).is_none());

        assert!(matches!(piece_notifier.claim(piece_id), Claim::Owner));

        let notifier = piece_notifier.get(piece_id).unwrap();

        let Claim::InFlight(in_flight) = piece_notifier.claim(piece_id) else {
            unreachable!()
        };
        assert!(Arc::ptr_eq(&notifier, &in_flight));

        let notified = notifier.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        piece_notifier.remove_and_notify(piece_id);
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .unwrap();

        assert!(piece_notifier.get(piece_id).is_none());

        piece_notifier.remove_and_notify(piece_id);
        assert!(matches!(piece_notifier.claim(piece_id), Claim::Owner));
    }

    #[test]
    fn claim_is_keyed_by_piece_id() {
        let piece_notifier = PieceNotifier::default();
        let piece_id = "d3add1f66b0d0b8083f14479d6e181ec9e2b34cf07d4a1a2ee2fcf51d3a3f14a-0";
        let other_piece_id = "d3add1f66b0d0b8083f14479d6e181ec9e2b34cf07d4a1a2ee2fcf51d3a3f14a-1";

        assert!(matches!(piece_notifier.claim(piece_id), Claim::Owner));
        assert!(matches!(piece_notifier.claim(other_piece_id), Claim::Owner));
        assert!(!Arc::ptr_eq(
            &piece_notifier.get(piece_id).unwrap(),
            &piece_notifier.get(other_piece_id).unwrap()
        ));

        piece_notifier.remove_and_notify(piece_id);
        assert!(piece_notifier.get(piece_id).is_none());
        assert!(piece_notifier.get(other_piece_id).is_some());
    }
}
