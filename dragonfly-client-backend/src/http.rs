/*
 *     Copyright 2024 The Dragonfly Authors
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

//! HTTP/HTTPS backend implementation for downloading files from web servers.
//!
//! This module provides support for the `http://` and `https://` URL schemes to download
//! files from any HTTP-compatible server. It handles connection pooling, automatic retries
//! with exponential backoff, TLS certificate management, and 307 Temporary Redirect caching
//! to optimize performance for object storage services.
//!
//! # URL Format
//!
//! The URL format is standard HTTP/HTTPS:
//! - `http://<host>[:<port>]/<path>`
//! - `https://<host>[:<port>]/<path>`
//!
//! Examples:
//! - `http://example.com/data/model.bin` - Download via HTTP
//! - `https://cdn.example.com/releases/v1.0/archive.tar.gz` - Download via HTTPS
//! - `https://s3.amazonaws.com/bucket/key` - Download from object storage
//!
//! # Features
//!
//! - **Connection Pooling**: Reuses one connection pool, with one connection per in-flight request.
//! - **Automatic Retries**: Uses exponential backoff for transient failures.
//! - **307 Redirect Caching**: Caches temporary redirects to reduce round trips to origin servers.
//! - **Custom Headers**: Supports custom request headers configured in dfdaemon config.
//! - **TLS Support**: Handles custom CA certificates and TLS verification.
//!
//! # Authentication
//!
//! Authentication is handled through custom HTTP headers configured in the dfdaemon
//! configuration file or passed directly in the request headers.

use crate::{
    empty_body, Backend, Body, ExistsRequest, GetRequest, GetResponse, PutRequest, PutResponse,
    StatRequest, StatResponse, DEFAULT_CONNECT_TIMEOUT, DEFAULT_USER_AGENT, KEEP_ALIVE_INTERVAL,
    POOL_MAX_IDLE_PER_HOST,
};
use async_trait::async_trait;
use dragonfly_api::common::v2::Range;
use dragonfly_client_core::{
    error::{ErrorType, OrErr},
    Error, Result,
};
use dragonfly_client_util::http::validate_ranged_response;
use dragonfly_client_util::tls::NoVerifier;
use futures::{StreamExt, TryStreamExt};
use http::header::{
    HeaderName, HeaderValue, CONTENT_LENGTH, CONTENT_RANGE, LOCATION, RANGE, TRANSFER_ENCODING,
    USER_AGENT,
};
use lru::LruCache;
use reqwest::header::HeaderMap;
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
use reqwest_retry::{policies::ExponentialBackoff, RetryTransientMiddleware};
use rustls_pki_types::CertificateDer;
use std::collections::HashMap;
use std::error::Error as _;
use std::io::Error as IOError;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_util::io::StreamReader;
use tracing::{debug, error, instrument};
use url::Url;

/// The HTTP scheme.
pub const HTTP_SCHEME: &str = "http";

/// The HTTPS scheme.
pub const HTTPS_SCHEME: &str = "https";

/// The user agent header.
pub const USER_AGENT_HEADER: &str = "user-agent";

/// Stores a temporary redirect entry with its creation time.
#[derive(Clone, Debug)]
struct TemporaryRedirectEntry {
    /// The redirect Location URL.
    url: String,

    /// The time when the entry was created.
    created_at: Instant,
}

/// The HTTP backend.
pub struct HTTP {
    /// The scheme of the HTTP backend.
    scheme: String,

    /// The reqwest client. Over HTTP/1.1 each in-flight request holds its own connection,
    /// so concurrent requests to an origin open multiple TCP connections from one pool.
    client: ClientWithMiddleware,

    /// The custom request headers configurated in the dfdaemon config,
    /// which will insert to the each request if original header is not already set.
    request_header: Option<HashMap<String, String>>,

    /// The maximum number of retry attempts when a chunk request to the backend
    /// storage fails. Once this limit is reached, the request will be considered
    /// failed and an error will be returned.
    max_retries: u32,

    /// Temporary redirects stores 307 redirect url with TTL (LRU eviction).
    temporary_redirects: Arc<Mutex<LruCache<String, TemporaryRedirectEntry>>>,

    /// Caching 307 redirects can avoid extra round trips to the origin server for subsequent
    /// requests.
    enable_cache_temporary_redirect: bool,

    /// Cache TTL for temporary redirects. If a cached redirect is older than this duration, it
    /// will be considered expired and removed from the cache.
    cache_temporary_redirect_ttl: Duration,

    /// Enable hickory DNS resolver for reqwest client. It can be enabled to improve DNS resolution
    /// performance
    enable_hickory_dns: bool,
}

/// Implements the http interface.
impl HTTP {
    /// The default capacity for temporary redirect cache.
    const DEFAULT_CACHE_TEMPORARY_REDIRECT_CAPACITY: usize = 1000;

    /// Creates a new HTTP backend.
    ///
    /// If `tls_client_config` is `None`, server certificate verification is skipped.
    pub fn new(
        scheme: &str,
        request_header: Option<HashMap<String, String>>,
        max_retries: u32,
        enable_cache_temporary_redirect: bool,
        cache_temporary_redirect_ttl: Duration,
        enable_hickory_dns: bool,
        tls_client_config: Option<rustls::ClientConfig>,
    ) -> Result<HTTP> {
        // Use the given TLS client config, or skip server certificate verification by default.
        let tls_client_config = tls_client_config.unwrap_or_else(|| {
            rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(NoVerifier::new())
                .with_no_client_auth()
        });

        // Disable automatic compression to prevent double-decompression issues.
        //
        // Problem scenario:
        // 1. Origin server supports gzip and returns "content-encoding: gzip" header.
        // 2. Backend decompresses the response and stores uncompressed content to disk.
        // 3. When user's client downloads via dfdaemon proxy, the original "content-encoding: gzip".
        //    header is forwarded to it.
        // 4. User's client attempts to decompress the already-decompressed content, causing errors.
        //
        // Solution: Disable all compression formats (gzip, brotli, zstd, deflate) to ensure
        // we receive and store uncompressed content, eliminating the double-decompression issue.
        let client = reqwest::Client::builder()
            // Disable automatic compression to prevent double-decompression issues.
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .http1_only()
            .hickory_dns(enable_hickory_dns)
            .use_preconfigured_tls(tls_client_config)
            .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
            .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
            .tcp_keepalive(KEEP_ALIVE_INTERVAL)
            .tcp_nodelay(true)
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                if enable_cache_temporary_redirect
                    && attempt.status() == reqwest::StatusCode::TEMPORARY_REDIRECT
                {
                    attempt.stop()
                } else {
                    attempt.follow()
                }
            })) // Disable automatic redirects when status is 307.
            .build()?;

        let retry_policy = ExponentialBackoff::builder().build_with_max_retries(max_retries);
        let client = ClientBuilder::new(client)
            .with(RetryTransientMiddleware::new_with_policy(retry_policy))
            .build();

        Ok(Self {
            scheme: scheme.to_string(),
            client,
            request_header,
            max_retries,
            temporary_redirects: Arc::new(Mutex::new(LruCache::new(
                NonZeroUsize::new(Self::DEFAULT_CACHE_TEMPORARY_REDIRECT_CAPACITY).unwrap(),
            ))),
            enable_cache_temporary_redirect,
            cache_temporary_redirect_ttl,
            enable_hickory_dns,
        })
    }

    /// Returns a new reqwest client.
    fn client(
        &self,
        client_cert: Option<Vec<CertificateDer<'static>>>,
        enable_hickory_dns: bool,
    ) -> Result<ClientWithMiddleware> {
        match client_cert.as_ref() {
            Some(client_cert) => {
                let mut root_cert_store = rustls::RootCertStore::empty();
                root_cert_store.add_parsable_certificates(client_cert.to_owned());

                // TLS client config using the custom CA store for lookups.
                let client_config_builder = rustls::ClientConfig::builder()
                    .with_root_certificates(root_cert_store)
                    .with_no_client_auth();

                // Disable automatic compression to prevent double-decompression issues.
                //
                // Problem scenario:
                // 1. Origin server supports gzip and returns "content-encoding: gzip" header.
                // 2. Backend decompresses the response and stores uncompressed content to disk.
                // 3. When user's client downloads via dfdaemon proxy, the original "content-encoding: gzip".
                //    header is forwarded to it.
                // 4. User's client attempts to decompress the already-decompressed content, causing errors.
                //
                // Solution: Disable all compression formats (gzip, brotli, zstd, deflate) to ensure
                // we receive and store uncompressed content, eliminating the double-decompression issue.
                let client = reqwest::Client::builder()
                    .no_gzip()
                    .no_brotli()
                    .no_zstd()
                    .no_deflate()
                    .http1_only()
                    .hickory_dns(enable_hickory_dns)
                    .use_preconfigured_tls(client_config_builder)
                    .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
                    .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
                    .tcp_keepalive(KEEP_ALIVE_INTERVAL)
                    .tcp_nodelay(true)
                    .redirect(reqwest::redirect::Policy::custom({
                        let enable_cache_temporary_redirect = self.enable_cache_temporary_redirect;
                        move |attempt| {
                            if enable_cache_temporary_redirect
                                && attempt.status() == reqwest::StatusCode::TEMPORARY_REDIRECT
                            {
                                attempt.stop()
                            } else {
                                attempt.follow()
                            }
                        }
                    })) // Disable automatic redirects when status is 307.
                    .build()?;

                let retry_policy =
                    ExponentialBackoff::builder().build_with_max_retries(self.max_retries);
                let client = ClientBuilder::new(client)
                    .with(RetryTransientMiddleware::new_with_policy(retry_policy))
                    .build();

                Ok(client)
            }
            // Use the HTTP client with the configured backend TLS settings.
            None => Ok(self.client.clone()),
        }
    }

    // Make custom request headers to the request header map.
    fn make_request_headers(
        &self,
        request_header: &mut HeaderMap,
        range: Option<Range>,
    ) -> Result<()> {
        // Add Range header if present in the request.
        if let Some(range) = &range {
            request_header.insert(
                RANGE,
                format!("bytes={}-{}", range.start, range.start + range.length - 1).parse()?,
            );
        };

        // Make the user agent if not specified in header.
        request_header
            .entry(USER_AGENT)
            .or_insert(HeaderValue::from_static(DEFAULT_USER_AGENT));

        // Make custom request headers if provided and not defined in original request header.
        if let Some(custom_headers) = &self.request_header {
            for (key, value) in custom_headers {
                let header_key: HeaderName = key.parse()?;
                request_header.entry(header_key).or_insert(value.parse()?);
            }
        }

        Ok(())
    }

    /// Get the cached temporary redirect URL if exists and not expired.
    async fn get_temporary_redirect_url(&self, url: &str) -> Option<String> {
        let mut temporary_redirects = self.temporary_redirects.lock().await;
        if let Some(entry) = temporary_redirects.get(url) {
            if entry.created_at + self.cache_temporary_redirect_ttl > Instant::now() {
                debug!(
                    "found cached temporary redirect for {} -> {}",
                    url, entry.url
                );

                return Some(entry.url.clone());
            } else {
                debug!("cached temporary redirect for {} expired", url);
                temporary_redirects.pop(url);
            }
        }

        None
    }

    /// Store the temporary redirect URL in the cache.
    async fn store_temporary_redirect_url(&self, original_url: &str, target_url: &str) {
        if !self.enable_cache_temporary_redirect {
            return;
        }

        // Only cache absolute URLs. A relative path (e.g. "/new/path") cannot be used
        // as a standalone redirect target in subsequent requests, so skip caching it.
        match Url::parse(target_url) {
            Ok(parsed) if parsed.has_host() => {}
            _ => {
                debug!(
                    "skipping cache for relative redirect {} -> {}",
                    original_url, target_url
                );

                return;
            }
        }

        let mut temporary_redirects = self.temporary_redirects.lock().await;
        temporary_redirects.put(
            original_url.to_string(),
            TemporaryRedirectEntry {
                url: target_url.to_string(),
                created_at: Instant::now(),
            },
        );

        debug!(
            "caching temporary redirect {} -> {}",
            original_url, target_url
        );
    }
}

/// Implements the Backend trait.
#[async_trait]
impl Backend for HTTP {
    /// Returns the scheme of the HTTP backend.
    fn scheme(&self) -> String {
        self.scheme.clone()
    }

    /// Stat the metadata from the backend.
    #[instrument(skip_all)]
    async fn stat(&self, request: StatRequest) -> Result<StatResponse> {
        debug!(
            "stat request {} {}: {:?}",
            request.task_id, request.url, request.http_header
        );

        // The header of the request is required.
        let mut request_header = request
            .http_header
            .ok_or(Error::InvalidParameter)
            .inspect_err(|_err| {
                error!("request header is missing");
            })?;

        // Make the custom request headers with "Range: bytes=0-0", so the origin returns
        // 206 Partial Content with the total length in the Content-Range header and a
        // one-byte body, instead of streaming the whole object body for the stat request.
        self.make_request_headers(
            &mut request_header,
            Some(Range {
                start: 0,
                length: 1,
            }),
        )?;

        // Request the cached temporary redirect for this URL if exists. If it is rejected with a
        // client error other than 416, e.g. its signed URL has expired, remove it from the
        // cache and request the URL itself.
        let (request_url, request_header, redirect_result) =
            match self.get_temporary_redirect_url(&request.url).await {
                Some(redirect_url) => {
                    let mut redirect_headers = request_header.clone();
                    remove_sensitive_headers(
                        &mut redirect_headers,
                        &redirect_url.parse()?,
                        &request.url.parse()?,
                    );

                    let redirect_result = self
                        .client(request.client_cert.clone(), self.enable_hickory_dns)?
                        .get(&redirect_url)
                        .headers(redirect_headers.clone())
                        .timeout(request.timeout)
                        .send()
                        .await;
                    if redirect_result.as_ref().is_ok_and(|response| {
                        response.status().is_client_error()
                            && response.status() != reqwest::StatusCode::RANGE_NOT_SATISFIABLE
                    }) {
                        debug!(
                            "stat request got rejected by cached temporary redirect {} {}",
                            request.task_id, redirect_url
                        );

                        self.temporary_redirects.lock().await.pop(&request.url);
                        (request.url.clone(), request_header, None)
                    } else {
                        (redirect_url, redirect_headers, Some(redirect_result))
                    }
                }
                None => (request.url.clone(), request_header, None),
            };

        // The signature in the signed URL generated by the object storage client will include
        // the request method. Therefore, the signed URL of the GET method cannot be requested
        // through the HEAD method. Use GET request to replace of HEAD request
        // to get header and status code.
        let result = match redirect_result {
            Some(redirect_result) => redirect_result,
            None => {
                self.client(request.client_cert.clone(), self.enable_hickory_dns)?
                    .get(&request_url)
                    .headers(request_header.clone())
                    .timeout(request.timeout)
                    .send()
                    .await
            }
        };

        let response = match result {
            Ok(response) if response.status() == reqwest::StatusCode::TEMPORARY_REDIRECT => {
                if let Some(location) = response.headers().get(LOCATION) {
                    let location = location.to_str().or_err(ErrorType::ParseError)?;
                    let base_url = Url::parse(&request.url).or_err(ErrorType::ParseError)?;
                    let redirect_url = base_url.join(location).or_err(ErrorType::ParseError)?;
                    debug!(
                        "stat request got 307 Temporary Redirect, following redirect {} -> {}",
                        request.url, redirect_url
                    );

                    self.store_temporary_redirect_url(&request.url, location.as_ref())
                        .await;

                    // Strips sensitive headers when following a cross-origin redirect.
                    let mut redirect_headers = request_header.clone();
                    remove_sensitive_headers(
                        &mut redirect_headers,
                        &redirect_url,
                        &request.url.parse()?,
                    );

                    match self
                        .client(request.client_cert.clone(), self.enable_hickory_dns)?
                        .get(redirect_url.clone())
                        .headers(redirect_headers)
                        .timeout(request.timeout)
                        .send()
                        .await
                    {
                        Ok(response) => response,
                        Err(err) => {
                            error!(
                                "stat request failed {} {}: {}",
                                request.task_id, redirect_url, err
                            );

                            return Ok(StatResponse {
                                success: false,
                                content_length: None,
                                http_header: None,
                                http_status_code: None,
                                entries: Vec::new(),
                                error_message: Some(err.to_string()),
                            });
                        }
                    }
                } else {
                    error!(
                        "stat request got 307 Temporary Redirect without Location header {} {}",
                        request.task_id, request_url
                    );

                    return Ok(StatResponse {
                        success: false,
                        content_length: None,
                        http_header: None,
                        http_status_code: None,
                        entries: Vec::new(),
                        error_message: Some(
                            "got 307 Temporary Redirect without Location header".to_string(),
                        ),
                    });
                }
            }
            Ok(response) if response.status() == reqwest::StatusCode::RANGE_NOT_SATISFIABLE => {
                // For zero-byte files, some servers return 416 Range Not Satisfiable for
                // the "bytes=0-0" request. Retry with a GET request without the Range
                // header to retrieve headers. Keep this before the Transfer-Encoding case:
                // object storage such as S3 sends the 416 body chunked, and rejects the
                // HEAD retry for a URL presigned for GET.
                debug!(
                    "stat request got 416 Range Not Satisfiable, retrying without Range {} {}",
                    request.task_id, request_url,
                );

                let mut request_header = request_header.clone();
                request_header.remove(RANGE);
                match self
                    .client(request.client_cert.clone(), self.enable_hickory_dns)?
                    .get(&request_url)
                    .headers(request_header)
                    .timeout(request.timeout)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(err) => {
                        error!(
                            "stat request failed without Range {} {}: {}",
                            request.task_id, request_url, err
                        );

                        return Ok(StatResponse {
                            success: false,
                            content_length: None,
                            http_header: None,
                            http_status_code: None,
                            entries: Vec::new(),
                            error_message: Some(err.to_string()),
                        });
                    }
                }
            }
            Ok(response)
                if response.headers().get(TRANSFER_ENCODING).is_some()
                    && response.headers().get(CONTENT_LENGTH).is_none() =>
            {
                // If the response has Transfer-Encoding header but no Content-Length header,
                // retry with HEAD request to get the correct Content-Length.
                debug!(
                    "stat request got Transfer-Encoding header, retrying with HEAD {} {}",
                    request.task_id, request.url,
                );

                match self
                    .client(request.client_cert.clone(), self.enable_hickory_dns)?
                    .head(&request_url)
                    .headers(request_header.clone())
                    .timeout(request.timeout)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(err) => {
                        error!(
                            "stat request failed with HEAD {} {}: {}",
                            request.task_id, request_url, err
                        );

                        return Ok(StatResponse {
                            success: false,
                            content_length: None,
                            http_header: None,
                            http_status_code: None,
                            entries: Vec::new(),
                            error_message: Some(err.to_string()),
                        });
                    }
                }
            }
            Ok(response) => response,
            Err(err) => {
                error!(
                    "stat request failed with GET {} {}: {}",
                    request.task_id, request_url, err
                );

                return Ok(StatResponse {
                    success: false,
                    content_length: None,
                    http_header: None,
                    http_status_code: None,
                    entries: Vec::new(),
                    error_message: None,
                });
            }
        };

        let response_status_code = response.status();
        let mut response_header = response.headers().clone();
        let content_length = if response_status_code == reqwest::StatusCode::PARTIAL_CONTENT {
            // The total length of a ranged response is in the Content-Range header,
            // e.g. "bytes 0-0/1048576".
            let content_length = response_header
                .get(CONTENT_RANGE)
                .and_then(|content_range| content_range.to_str().ok())
                .and_then(|content_range| content_range.rsplit_once('/'))
                .and_then(|(_, total)| total.parse::<u64>().ok());

            if content_length.is_none() {
                error!(
                    "stat request got 206 Partial Content without valid Content-Range {} {}",
                    request.task_id, request_url
                );
            }

            // Read the one-byte body to completion, so the connection can be reused by
            // the connection pool instead of being closed with an unread body.
            if let Err(err) = response.bytes().await {
                debug!(
                    "stat request failed to read response body {} {}: {}",
                    request.task_id, request_url, err
                );
            }

            // Rewrite the 206-shaped headers to look like the full-object response, since
            // the response header is persisted as the task response header and echoed to
            // the clients.
            response_header.remove(CONTENT_RANGE);
            if let Some(content_length) = content_length {
                response_header.insert(CONTENT_LENGTH, HeaderValue::from(content_length));
            }

            content_length
        } else {
            let content_length = match response_header.get(CONTENT_LENGTH) {
                Some(content_length) => content_length.to_str()?.parse::<u64>().ok(),
                None => response.content_length(),
            };

            // Drop the response body to avoid reading it.
            drop(response);
            content_length
        };

        debug!(
            "stat response {} {}: {:?} {:?} {:?}",
            request.task_id, request_url, response_status_code, content_length, response_header
        );

        Ok(StatResponse {
            success: response_status_code.is_success(),
            content_length,
            http_header: Some(response_header),
            http_status_code: Some(response_status_code),
            error_message: Some(response_status_code.to_string()),
            entries: Vec::new(),
        })
    }

    /// Get the content from the backend.
    #[instrument(skip_all)]
    async fn get(&self, request: GetRequest) -> Result<GetResponse<Body>> {
        debug!(
            "get request {} {} {}: {:?}",
            request.task_id, request.piece_id, request.url, request.http_header
        );

        // The header of the request is required.
        let mut request_header = request
            .http_header
            .ok_or(Error::InvalidParameter)
            .inspect_err(|_err| {
                error!("request header is missing");
            })?;

        // Make the custom request headers.
        self.make_request_headers(&mut request_header, request.range)?;

        // Request the cached temporary redirect for this URL if exists. If it is rejected with a
        // client error other than 416, e.g. its signed URL has expired, remove it from the
        // cache and request the URL itself.
        let (request_url, request_header, redirect_result) =
            match self.get_temporary_redirect_url(&request.url).await {
                Some(redirect_url) => {
                    let mut redirect_headers = request_header.clone();
                    remove_sensitive_headers(
                        &mut redirect_headers,
                        &redirect_url.parse()?,
                        &request.url.parse()?,
                    );

                    let redirect_result = self
                        .client(request.client_cert.clone(), self.enable_hickory_dns)?
                        .get(&redirect_url)
                        .headers(redirect_headers.clone())
                        .timeout(request.timeout)
                        .send()
                        .await;
                    if redirect_result.as_ref().is_ok_and(|response| {
                        response.status().is_client_error()
                            && response.status() != reqwest::StatusCode::RANGE_NOT_SATISFIABLE
                    }) {
                        debug!(
                            "get request got rejected by cached temporary redirect {} {} {}",
                            request.task_id, request.piece_id, redirect_url
                        );

                        self.temporary_redirects.lock().await.pop(&request.url);
                        (request.url.clone(), request_header, None)
                    } else {
                        (redirect_url, redirect_headers, Some(redirect_result))
                    }
                }
                None => (request.url.clone(), request_header, None),
            };

        let result = match redirect_result {
            Some(redirect_result) => redirect_result,
            None => {
                self.client(request.client_cert.clone(), self.enable_hickory_dns)?
                    .get(&request_url)
                    .headers(request_header.clone())
                    .timeout(request.timeout)
                    .send()
                    .await
            }
        };

        let mut response = match result {
            Ok(response) => response,
            Err(err) => {
                error!(
                    "get request failed {} {} {}: {}",
                    request.task_id, request.piece_id, request_url, err
                );

                return Ok(GetResponse {
                    success: false,
                    http_header: None,
                    http_status_code: None,
                    reader: empty_body(),
                    error_message: Some(err.to_string()),
                });
            }
        };

        // If the response is a 307 Temporary Redirect, follow the redirect manually.
        if response.status() == reqwest::StatusCode::TEMPORARY_REDIRECT {
            if let Some(location) = response.headers().get(LOCATION) {
                let location = location.to_str().or_err(ErrorType::ParseError)?;
                let base_url = Url::parse(&request.url).or_err(ErrorType::ParseError)?;
                let redirect_url = base_url.join(location).or_err(ErrorType::ParseError)?;
                debug!(
                    "get request got 307 Temporary Redirect, following redirect {} -> {}",
                    request.url, redirect_url
                );

                self.store_temporary_redirect_url(&request.url, location.as_ref())
                    .await;

                // Strips sensitive headers when following a cross-origin redirect.
                let mut redirect_headers = request_header.clone();
                remove_sensitive_headers(
                    &mut redirect_headers,
                    &redirect_url,
                    &request.url.parse()?,
                );

                response = match self
                    .client(request.client_cert.clone(), self.enable_hickory_dns)?
                    .get(redirect_url.clone())
                    .headers(redirect_headers)
                    .timeout(request.timeout)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(err) => {
                        error!(
                            "get request failed {} {} {}: {}",
                            request.task_id, request.piece_id, redirect_url, err
                        );

                        return Ok(GetResponse {
                            success: false,
                            http_header: None,
                            http_status_code: None,
                            reader: empty_body(),
                            error_message: Some(err.to_string()),
                        });
                    }
                };
            }
        }

        let response_header = response.headers().clone();
        let response_status_code = response.status();
        if let Err(err) =
            validate_ranged_response(request.range, response_status_code, &response_header)
        {
            error!(
                "get request failed {} {} {}: {}",
                request.task_id, request.piece_id, request_url, err
            );

            return Ok(GetResponse {
                success: false,
                http_header: Some(response_header),
                http_status_code: Some(response_status_code),
                reader: empty_body(),
                error_message: Some(err.to_string()),
            });
        }

        // Non-redirect response or redirect without Location header
        let response_reader = StreamReader::new(
            response
                .bytes_stream()
                .map_err(move |err| {
                    let mut chain = err.to_string();
                    let mut source = err.source();
                    while let Some(err) = source {
                        chain.push_str(": ");
                        chain.push_str(&err.to_string());
                        source = err.source();
                    }

                    IOError::other(chain)
                })
                .boxed(),
        );

        debug!(
            "get response {} {}: {:?} {:?}",
            request.task_id, request.piece_id, response_status_code, response_header,
        );

        Ok(GetResponse {
            success: response_status_code.is_success(),
            http_header: Some(response_header),
            http_status_code: Some(response_status_code),
            reader: response_reader,
            error_message: Some(response_status_code.to_string()),
        })
    }

    /// Put the content to the backend.
    #[instrument(level = "debug", skip_all)]
    async fn put(&self, _request: PutRequest) -> Result<PutResponse> {
        unimplemented!()
    }

    /// Exists checks whether the file exists in the backend.
    #[instrument(skip_all)]
    async fn exists(&self, request: ExistsRequest) -> Result<bool> {
        debug!(
            "exists request {} {}: {:?}",
            request.task_id, request.url, request.http_header
        );

        // The header of the request is required.
        let mut request_header = request
            .http_header
            .ok_or(Error::InvalidParameter)
            .inspect_err(|_err| {
                error!("request header is missing");
            })?;

        // Make the custom request headers.
        self.make_request_headers(&mut request_header, None)?;

        // The signature in the signed URL generated by the object storage client will include
        // the request method. Therefore, the signed URL of the GET method cannot be requested
        // through the HEAD method. Use GET request to replace of HEAD request
        // to get header and status code.
        let response = match self
            .client(request.client_cert.clone(), self.enable_hickory_dns)?
            .get(&request.url)
            .headers(request_header.clone())
            // Add Range header to ensure Content-Length is returned in response headers.
            // Some servers (especially when using Transfer-Encoding: chunked,
            // refer to https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/Transfer-Encoding.) may not
            // include Content-Length in HEAD requests. Using "bytes=0-" requests the
            // entire file starting from byte 0, forcing the server to include file size
            // information in the response headers.
            .header(RANGE, "bytes=0-")
            .timeout(request.timeout)
            .send()
            .await
        {
            Ok(response) if response.status() == reqwest::StatusCode::RANGE_NOT_SATISFIABLE => {
                // For zero-byte files, some servers return 416 Range Not Satisfiable.
                // Retry with a GET request without the Range header to retrieve headers.
                debug!(
                    "exists request got 416 Range Not Satisfiable, retrying with HEAD {} {}",
                    request.task_id, request.url
                );

                self.client(request.client_cert.clone(), self.enable_hickory_dns)?
                    .get(&request.url)
                    .headers(request_header.clone())
                    .timeout(request.timeout)
                    .send()
                    .await
                    .inspect_err(|err| {
                        error!(
                            "exists request failed {} {}: {}",
                            request.task_id, request.url, err
                        );
                    })?
            }
            Ok(response) => response,
            Err(err) => {
                error!(
                    "exists request failed {} {}: {}",
                    request.task_id, request.url, err
                );

                return Err(Error::ReqwestMiddlewareError(err));
            }
        };

        let response_status_code = response.status();
        debug!(
            "exists response {} {}: {:?} {:?}",
            request.task_id,
            request.url,
            response_status_code,
            response.headers()
        );

        // Drop the response body to avoid reading it.
        drop(response);
        Ok(response_status_code.is_success())
    }
}

/// Strips sensitive headers when following a cross-origin redirect.
///
/// This replicates the behavior of reqwest's internal `remove_sensitive_headers`:
/// https://github.com/seanmonstar/reqwest/blob/v0.12.15/src/redirect.rs#L134
///
/// Per RFC 9110 §15.4, user agents SHOULD strip credentials when redirecting
/// to a different origin.
fn remove_sensitive_headers(headers: &mut HeaderMap, next: &Url, previous: &Url) {
    if next.host() != previous.host()
        || next.port_or_known_default() != previous.port_or_known_default()
    {
        headers.remove(reqwest::header::AUTHORIZATION);
        headers.remove(reqwest::header::COOKIE);
        headers.remove("cookie2");
        headers.remove(reqwest::header::PROXY_AUTHORIZATION);
        headers.remove(reqwest::header::WWW_AUTHENTICATE);
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::type_complexity)]

    use super::*;
    use dragonfly_client_util::tls::{
        install_crypto_provider, load_certs_from_pem, load_key_from_pem, load_rustls_client_config,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use reqwest::StatusCode;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpSocket, TcpStream};
    use tokio::sync::Barrier;
    use tokio_rustls::rustls::ServerConfig;
    use tokio_rustls::TlsAcceptor;
    use wiremock::{
        matchers::{header, method, path},
        Mock, MockServer, ResponseTemplate,
    };

    const SERVER_CERT: &str = r#"""
-----BEGIN CERTIFICATE-----
MIIDsjCCApqgAwIBAgIUCGVh9Btth+ucS6niZsWZb+q6m6UwDQYJKoZIhvcNAQEL
BQAwYjELMAkGA1UEBhMCQ04xEDAOBgNVBAgMB0JlaWppbmcxEDAOBgNVBAcMB0Jl
aWppbmcxEDAOBgNVBAoMB1Rlc3QgQ0ExCzAJBgNVBAsMAklUMRAwDgYDVQQDDAdU
ZXN0IENBMCAXDTI2MDMwMzAyNTU0MloYDzIxMjYwMjA3MDI1NTQyWjBoMQswCQYD
VQQGEwJDTjEQMA4GA1UECAwHQmVpamluZzEQMA4GA1UEBwwHQmVpamluZzEUMBIG
A1UECgwLVGVzdCBTZXJ2ZXIxCzAJBgNVBAsMAklUMRIwEAYDVQQDDAlsb2NhbGhv
c3QwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQC0yUjumwCpg3E1a6s0
CXCruDZfYnggL4McjOOh9buznUN8S2k9as+/+RWYOUecwzayHPUbvpp3Fluaxo9v
YzWSG+TQTf8IXugoECaETsw0nArhjXyOBwhXsA3N6GaAXGSQfqXHNG+IuA0AoX/H
2HiS/QynQXh41BLRZRxlPRYpcUnmWDDk9R82IYpeFx0mGuVzOTh/uiOH2hkL3pEq
hzauEiiK5R26Nr3zPMfKYbIrxCzNLPnk4IiBxdJhhV2c5Eq5XsgNTKcnCOEiScki
Wb+h1tYrEqPi0sdf0JSVd/kL1qyJaSKWK/WJK3TPvpjgnNXBzMOo4wIOA0Aa11OR
ZkSbAgMBAAGjWDBWMBQGA1UdEQQNMAuCCWxvY2FsaG9zdDAdBgNVHQ4EFgQU+qu/
f2ma5LrwFTe4Q8ja9TCCGJwwHwYDVR0jBBgwFoAUSG2Qa0ZPJS8oNv+TDI3N8YOX
TaAwDQYJKoZIhvcNAQELBQADggEBAJWrcf4LOrs95N++0C48HnV0D+3FgcakW7zb
VgJj1ixcCWRbOrnwcjbxVc5OgNY51hq+ixfvLICb0/joYuR/gKWtl8m+ziFzXU3x
3k6G1iS7gFRj/DS4cYH/qwfFEAMxBNREIqZA8DwVsCuuj0isgPRIwSF9o4ZwfzbC
k6ISsAPxnU/rVx+dc25uEqGb+ys6OlO56zTosMSA4Nj95UmZcBS6WbTFbU3IRbvT
N8vGgI5iEEJskRO3Q1JxupHx79J5Zwuz9jmdkVFFgXP9QDOO5JoRnwKb+mvLtxB8
FpStz4dDsu3BN02H1rHDKporN2SMqYEEu45waQHAEA8zfAll2A0=
-----END CERTIFICATE-----
"""#;

    const SERVER_KEY: &str = r#"""
-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQC0yUjumwCpg3E1
a6s0CXCruDZfYnggL4McjOOh9buznUN8S2k9as+/+RWYOUecwzayHPUbvpp3Flua
xo9vYzWSG+TQTf8IXugoECaETsw0nArhjXyOBwhXsA3N6GaAXGSQfqXHNG+IuA0A
oX/H2HiS/QynQXh41BLRZRxlPRYpcUnmWDDk9R82IYpeFx0mGuVzOTh/uiOH2hkL
3pEqhzauEiiK5R26Nr3zPMfKYbIrxCzNLPnk4IiBxdJhhV2c5Eq5XsgNTKcnCOEi
SckiWb+h1tYrEqPi0sdf0JSVd/kL1qyJaSKWK/WJK3TPvpjgnNXBzMOo4wIOA0Aa
11ORZkSbAgMBAAECggEAOrjs+zAW8XjUA3WjKSZt1iFia+44tb+pF1N+NyPyIcAR
5SQ7nWr96031oTnt1HImaIl2Zloto0P8YlRfz98KThjIZI8JKYdmYmkIkc5kjywm
bqg+DoYjRBRYD4uPC9+2/KZeo8uY9PBPrOZIcroSRDB09TkTcC/2otR0ej/y3Ge3
LahzIyBIJ4wL5CErEOwjsXzUt7jO+WN7hFXRj0ezuZCJB6prt4viu2D6AmKAoPZY
naae3pqcVvnmQiTAI+KhOQuG5VzMWwDw8iu/QXCbYmN8k2LdF5TlgRsKFPyMXVHk
TYpc9DoGFVfq+T+EujBgMDVtVtZY43CTErCmyHQjlQKBgQDr+YrVMwiDdG3buUFM
q5bYBV29SmtcDbkKtYemhMBr+JL7B4meF1VsgvRPOs0376vQizBowB/39LlOxN4v
a5Qad1DtshwSZcXJsq5ZqQAumRjpsT7Ux4Kj2qqI+sx2fGqDAvgT1Hna3Aq9Y+8z
TJlkfigvhMxzlA9qiHRKSY58TwKBgQDEIMtaMmc7hZ5OmPDh1jdkclGSkVppbsJc
FJotqQzojcvfFY5c/whsPCkdazCN/NPZJvGTOjNVeqDhSuzkC7L90c7WmXaWPIqX
feKyB11YQp4m4wxUqQgaWzzwtUUA6UnbZm7QnK4ytiWsX5eMkcgK079B5iu8wqe1
55TJly2j9QKBgFZX3MDeB4NyGrCHPKl9L5ijfgVBMb9hFhAhFB2N/YqETeOkgmpi
R1OJJzPGZEjPXaLVC0WI5ymnVhbIWjQnvO1iMy6GOVdR/ekrhDgyamqigkcgH8lj
px2laTjt69p+88o0T+mRmXTHhvZ9lozCvm3S64lXoie4SVvFyidUetppAoGBAJue
rdwOvEzFU/xnbFK1p9QixUj33nZj9QIdMsziIyTvRgHn18NAdU10WudF4wv2vZ3D
QdGhT5QWrkq1Kcw04Dx32pf6wtaoiQt1TogWQeHDUjvm0iTmzlAjbvJL0snLUdgt
qeYLPElur+vbGaPnFIRKyaofWTr4dRxn+W4Pb551AoGBAOGO/1Ah4u6c+x9zPeva
VmCY9ufTi5Cp5CPEZRN1Dt48cEUMvIV3pOlwl/JUw9B5yJaKJTEffPo9MgEvGUoD
J7lEIkQHhDJUQaoN8WHlvRv6WBYadialvB5///diQBdNiOukbOSUVoCOR66NyM0k
ghc1mLbKHOuFh6/EslueNpOh
-----END PRIVATE KEY-----
"""#;

    const CA_CERT: &str = r#"""
-----BEGIN CERTIFICATE-----
MIIDpzCCAo+gAwIBAgIUe7Ya+eWGODaIaLGKFiHBzWR8I0IwDQYJKoZIhvcNAQEL
BQAwYjELMAkGA1UEBhMCQ04xEDAOBgNVBAgMB0JlaWppbmcxEDAOBgNVBAcMB0Jl
aWppbmcxEDAOBgNVBAoMB1Rlc3QgQ0ExCzAJBgNVBAsMAklUMRAwDgYDVQQDDAdU
ZXN0IENBMCAXDTI2MDMwMzAyNTU0MloYDzIxMjYwMjA3MDI1NTQyWjBiMQswCQYD
VQQGEwJDTjEQMA4GA1UECAwHQmVpamluZzEQMA4GA1UEBwwHQmVpamluZzEQMA4G
A1UECgwHVGVzdCBDQTELMAkGA1UECwwCSVQxEDAOBgNVBAMMB1Rlc3QgQ0EwggEi
MA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQCo3eryzhplBRTTRy+u4KLa3oyX
1cach8hmdPgrGLWDZkJexhMMgd8rky4PRypz2u0DedxKrQqod7e+ea91nblPXk9r
Yboqo75sTqtfPWIgsuEj6L552lzB/9Gkm56Bd+THIrzUNO6G76BCiUR0PEX+SbJb
znuiNTwgAmjXVW6P3sjETk6Sf1ePEUHSxjdff54SXq4jlryRZ3EEWErmPHT6twRg
3bGgTgXiakgYdsuTDE0L+F15TKKeqm90HCfCtzv8GjqT8YlNXl8ZQG+42321kiqP
z4Vg+K34i5atiysDJ2d1RBu1p2chnNI+pUd7p/hOSJqC00ZBw57sLcgBwgZlAgMB
AAGjUzBRMB0GA1UdDgQWBBRIbZBrRk8lLyg2/5MMjc3xg5dNoDAfBgNVHSMEGDAW
gBRIbZBrRk8lLyg2/5MMjc3xg5dNoDAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3
DQEBCwUAA4IBAQAiTbh2EHoy/MDfK0QBVDMIUaZW10dhrRnUGztiJ2AK1+Y6MOok
C8ovPXCeHt3mLlptnlnt04FIpOaQzuz8jo+rJu0tEdh1cJy7T7vxWZxhnQ3u0dr3
MewqYzM3i05/EmWn1PSzKMu4+fAc/cEyzdqULF7sb+nBcRdLuoLJkCkSz26ccROp
zEr1F+LxuslKmIu62w5PwvjQ9Hq2oH2GnhmjRXcX87lNsBOZrW0RmcLHTTqp/YJT
1TKCwXgwX6eCN103B1WO3IkPJZ8PgwEoEFXmE1NlPLGqqqd9J4wvfg0CiSRSM1j1
+4LNKz9FP28tWLMNZK1fmkU8Iv6UpASrGwAo
-----END CERTIFICATE-----
"""#;

    const WRONG_CA_CERT: &str = r#"""
-----BEGIN CERTIFICATE-----
MIIDqzCCApOgAwIBAgIUA2hjJ1hZToi943msnaCZtUq5rNkwDQYJKoZIhvcNAQEL
BQAwZDELMAkGA1UEBhMCQ04xEDAOBgNVBAgMB0JlaWppbmcxEDAOBgNVBAcMB0Jl
aWppbmcxETAPBgNVBAoMCFdyb25nIENBMQswCQYDVQQLDAJJVDERMA8GA1UEAwwI
V3JvbmcgQ0EwIBcNMjYwMzAzMDI1NTQyWhgPMjEyNjAyMDcwMjU1NDJaMGQxCzAJ
BgNVBAYTAkNOMRAwDgYDVQQIDAdCZWlqaW5nMRAwDgYDVQQHDAdCZWlqaW5nMREw
DwYDVQQKDAhXcm9uZyBDQTELMAkGA1UECwwCSVQxETAPBgNVBAMMCFdyb25nIENB
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAxYrk93GSr1ix4hVDG0Mq
WcDEdTH6l58GR+6GVRlYJdou30T3FRj+07t15Vy79haX4+H4vK82Tj/DtV+oSm9+
sHmt3LsnrPJgIowpXlH3SYMR9eA/YrPOd2Ei/R4hO4TuBmFhecBHseii97Lnv10g
JeFxLT2LZkrvC3mhrYvdt7s5EQgYh3H9oUci45QO+xKWfPQuuZbsTdCplWrORIr5
qvfw2xr401tsva9Z/Oy+bbMyyvk1qdBg0KFU/HYQRQqKOS8twya//LuBUFcBPvrU
Tv4XVdbGnyEPlJSegG+/XRmaOyUkoTTo893/X3oaM8y0quENl/9OXQ2X9c6Q4xIS
QQIDAQABo1MwUTAdBgNVHQ4EFgQUIhyb66/4ZO7E2xRCBnTtKwmkIjQwHwYDVR0j
BBgwFoAUIhyb66/4ZO7E2xRCBnTtKwmkIjQwDwYDVR0TAQH/BAUwAwEB/zANBgkq
hkiG9w0BAQsFAAOCAQEAR/6CYeE6YPupEIELSbAOO6HsFSWU0DC1AhayknAViM2g
gzICmCITXlPf4Pz+2eXA0vucjAftG0XUhwkfaUHR3/ZC4gy9Ya927+/8LZg71yiP
Bp8CslMEXUyIn+Buj0IDNgoX2fVug7E5hGSFjSkg5DCz1aExUbnPWEY16dQjFT9f
ctSOG3MLu/SFbXIDt4pIenLrcnq4x1GntvVwChFZymSCXrOsrv+ujRhL1rzfU0g6
pOjHJ3diEXrIXhgELj2gWQLptmlxmivtQXKC/4BuFUkeVzxd1f33Stdf56HH3KAk
LJ8gCHKBOJy9dW62DcRWw6zzlTtt9y18/Btx0Hpawg==
-----END CERTIFICATE-----
"""#;

    async fn start_https_server(cert_pem: &str, key_pem: &str) -> String {
        let server_certs = load_certs_from_pem(cert_pem).unwrap();
        let server_key = load_key_from_pem(key_pem).unwrap();
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(server_certs, server_key.clone_key())
            .unwrap();

        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let stream = acceptor.accept(stream).await.unwrap();
                    let service = hyper::service::service_fn(|_| async {
                        Ok::<_, hyper::Error>(hyper::Response::new("OK".to_string()))
                    });

                    hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await
                });
            }
        });

        format!("https://localhost:{}", addr.port())
    }

    async fn start_closing_server() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                drop(stream);
            }
        });

        format!("http://{addr}")
    }

    async fn start_full_backlog_server() -> (String, TcpListener, Vec<TcpStream>) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();

        let mut streams = Vec::new();
        while let Ok(Ok(stream)) =
            tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(addr)).await
        {
            streams.push(stream);
        }

        (format!("http://{addr}"), listener, streams)
    }

    async fn start_counting_server(barrier: Option<Arc<Barrier>>) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        tokio::spawn({
            let connections = connections.clone();
            async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    connections.fetch_add(1, Ordering::SeqCst);
                    let barrier = barrier.clone();
                    tokio::spawn(async move {
                        let mut request = Vec::new();
                        let mut buffer = [0u8; 1024];
                        loop {
                            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                                let n = stream.read(&mut buffer).await.unwrap();
                                if n == 0 {
                                    return;
                                }
                                request.extend_from_slice(&buffer[..n]);
                            }

                            request.clear();
                            if let Some(barrier) = &barrier {
                                barrier.wait().await;
                            }
                            stream
                                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\na")
                                .await
                                .unwrap();
                        }
                    });
                }
            }
        });

        (format!("http://{addr}/get"), connections)
    }

    #[tokio::test]
    async fn stat_reports_status_and_content_length() {
        install_crypto_provider().unwrap();

        let test_cases: Vec<(Vec<Mock>, fn(StatResponse))> = vec![
            (
                vec![Mock::given(method("GET")).and(path("/stat")).respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("Content-Type", "text/html; charset=UTF-8"),
                )],
                |response| {
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/stat"))
                    .and(header("range", "bytes=0-0"))
                    .respond_with(
                        ResponseTemplate::new(206)
                            .insert_header("Content-Range", "bytes 0-0/1048576")
                            .set_body_bytes(vec![0u8]),
                    )],
                |response| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::PARTIAL_CONTENT));
                    assert_eq!(response.content_length, Some(1048576));
                    let response_header = response.http_header.unwrap();
                    assert!(response_header.get("content-range").is_none());
                    assert_eq!(response_header.get("content-length").unwrap(), "1048576");
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/stat"))
                    .and(header("range", "bytes=0-0"))
                    .respond_with(
                        ResponseTemplate::new(206)
                            .insert_header("Content-Range", "bytes 0-0/*")
                            .set_body_bytes(vec![0u8]),
                    )],
                |response| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::PARTIAL_CONTENT));
                    assert_eq!(response.content_length, None);
                    assert!(response.http_header.unwrap().get("content-range").is_none());
                },
            ),
            (
                vec![
                    Mock::given(method("GET"))
                        .and(path("/stat"))
                        .and(header("range", "bytes=0-0"))
                        .respond_with(ResponseTemplate::new(416)),
                    Mock::given(method("GET")).and(path("/stat")).respond_with(
                        ResponseTemplate::new(200).insert_header("Content-Length", "0"),
                    ),
                ],
                |response| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(response.content_length, Some(0));
                },
            ),
            (
                // Object storage such as S3 returns the 416 for a zero-byte object as a chunked
                // error body, and rejects HEAD on a URL presigned for GET.
                vec![
                    Mock::given(method("GET"))
                        .and(path("/stat"))
                        .and(header("range", "bytes=0-0"))
                        .respond_with(
                            ResponseTemplate::new(416)
                                .insert_header("Transfer-Encoding", "chunked")
                                .set_body_string("<Error><Code>InvalidRange</Code></Error>"),
                        ),
                    Mock::given(method("HEAD"))
                        .and(path("/stat"))
                        .respond_with(ResponseTemplate::new(403)),
                    Mock::given(method("GET")).and(path("/stat")).respond_with(
                        ResponseTemplate::new(200).insert_header("Content-Length", "0"),
                    ),
                ],
                |response| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(response.content_length, Some(0));
                },
            ),
            (
                vec![
                    Mock::given(method("GET")).and(path("/stat")).respond_with(
                        ResponseTemplate::new(200)
                            .insert_header("Transfer-Encoding", "chunked")
                            .set_body_string("chunked body"),
                    ),
                    Mock::given(method("HEAD")).and(path("/stat")).respond_with(
                        ResponseTemplate::new(200).insert_header("Content-Length", "42"),
                    ),
                ],
                |response| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(response.content_length, Some(42));
                },
            ),
            (
                vec![
                    Mock::given(method("GET")).and(path("/stat")).respond_with(
                        ResponseTemplate::new(307).insert_header("Location", "/target"),
                    ),
                    Mock::given(method("GET"))
                        .and(path("/target"))
                        .respond_with(ResponseTemplate::new(200).set_body_string("target content")),
                ],
                |response| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(response.content_length, Some(14));
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/stat"))
                    .respond_with(ResponseTemplate::new(307))],
                |response| {
                    assert!(!response.success);
                    assert_eq!(response.http_status_code, None);
                    assert_eq!(
                        response.error_message.as_deref(),
                        Some("got 307 Temporary Redirect without Location header")
                    );
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/stat"))
                    .respond_with(ResponseTemplate::new(404))],
                |response| {
                    assert!(!response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::NOT_FOUND));
                },
            ),
        ];

        let http = HTTP::new(
            HTTP_SCHEME,
            None,
            1,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();
        for (mocks, expect) in test_cases {
            let server = MockServer::start().await;
            for mock in mocks {
                mock.mount(&server).await;
            }
            let response = http
                .stat(StatRequest {
                    task_id: "test".to_string(),
                    url: format!("{}/stat", server.uri()),
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: None,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            expect(response);
        }
    }

    #[tokio::test]
    async fn get_reports_status_and_body() {
        install_crypto_provider().unwrap();

        let test_cases: Vec<(Vec<Mock>, Option<Range>, fn(GetResponse<Body>, &str))> = vec![
            (
                vec![Mock::given(method("GET")).and(path("/get")).respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("Content-Type", "text/html; charset=UTF-8")
                        .set_body_string("OK"),
                )],
                None,
                |response, body| {
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(body, "OK");
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .and(header("range", "bytes=10-29"))
                    .respond_with(
                        ResponseTemplate::new(206)
                            .insert_header("Content-Range", "bytes 10-29/100")
                            .set_body_string("partial content"),
                    )],
                Some(Range {
                    start: 10,
                    length: 20,
                }),
                |response, body| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::PARTIAL_CONTENT));
                    assert_eq!(body, "partial content");
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .and(header("range", "bytes=0-19"))
                    .respond_with(ResponseTemplate::new(200).set_body_string("full body content"))],
                Some(Range {
                    start: 0,
                    length: 20,
                }),
                |response, body| {
                    assert!(response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(body, "full body content");
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .and(header("range", "bytes=10-29"))
                    .respond_with(ResponseTemplate::new(200).set_body_string("full body content"))],
                Some(Range {
                    start: 10,
                    length: 20,
                }),
                |response, body| {
                    assert!(!response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert!(response
                        .error_message
                        .unwrap()
                        .contains("expected 206 Partial Content"));
                    assert_eq!(body, "");
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .and(header("range", "bytes=10-29"))
                    .respond_with(
                        ResponseTemplate::new(206)
                            .insert_header("Content-Range", "bytes 0-19/100")
                            .set_body_string("partial content"),
                    )],
                Some(Range {
                    start: 10,
                    length: 20,
                }),
                |response, _| {
                    assert!(!response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::PARTIAL_CONTENT));
                    assert!(response
                        .error_message
                        .unwrap()
                        .contains("mismatches requested range"));
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .and(header("range", "bytes=10-29"))
                    .respond_with(ResponseTemplate::new(206).set_body_string("partial content"))],
                Some(Range {
                    start: 10,
                    length: 20,
                }),
                |response, _| {
                    assert!(!response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::PARTIAL_CONTENT));
                    assert!(response
                        .error_message
                        .unwrap()
                        .contains("missing Content-Range"));
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .respond_with(ResponseTemplate::new(307))],
                None,
                |response, _| {
                    assert!(!response.success);
                    assert_eq!(
                        response.http_status_code,
                        Some(StatusCode::TEMPORARY_REDIRECT)
                    );
                },
            ),
            (
                vec![Mock::given(method("GET"))
                    .and(path("/get"))
                    .respond_with(ResponseTemplate::new(404))],
                None,
                |response, _| {
                    assert!(!response.success);
                    assert_eq!(response.http_status_code, Some(StatusCode::NOT_FOUND));
                },
            ),
        ];

        let http = HTTP::new(
            HTTP_SCHEME,
            None,
            1,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();
        for (mocks, range, expect) in test_cases {
            let server = MockServer::start().await;
            for mock in mocks {
                mock.mount(&server).await;
            }
            let mut response = http
                .get(GetRequest {
                    task_id: "test".to_string(),
                    piece_id: "test".to_string(),
                    url: format!("{}/get", server.uri()),
                    range,
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: None,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            let body = response.text().await.unwrap();
            expect(response, &body);
        }
    }

    #[tokio::test]
    async fn get_opens_connections_only_for_concurrent_requests() {
        const REQUESTS: usize = 8;

        let test_cases = vec![(true, REQUESTS), (false, 1)];

        for (concurrent, expected_connections) in test_cases {
            let barrier = concurrent.then(|| Arc::new(Barrier::new(REQUESTS)));
            let (url, connections) = start_counting_server(barrier).await;
            let http = HTTP::new(
                HTTP_SCHEME,
                None,
                0,
                true,
                Duration::from_secs(600),
                true,
                None,
            )
            .unwrap();
            let request = || {
                http.get(GetRequest {
                    task_id: "test".to_string(),
                    piece_id: "test".to_string(),
                    url: url.clone(),
                    range: None,
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: None,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
            };

            if concurrent {
                for response in futures::future::join_all((0..REQUESTS).map(|_| request())).await {
                    assert_eq!(response.unwrap().text().await.unwrap(), "a");
                }
            } else {
                for _ in 0..REQUESTS {
                    assert_eq!(request().await.unwrap().text().await.unwrap(), "a");
                }
            }

            assert_eq!(connections.load(Ordering::SeqCst), expected_connections);
        }
    }

    #[tokio::test]
    async fn exists_reports_whether_the_file_exists() {
        install_crypto_provider().unwrap();

        let test_cases = vec![
            (vec![(None, 200)], true),
            (vec![(None, 404)], false),
            (vec![(Some("bytes=0-"), 416), (None, 200)], true),
        ];

        let http = HTTP::new(
            HTTP_SCHEME,
            None,
            1,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();
        for (responses, expected) in test_cases {
            let server = MockServer::start().await;
            for &(range, status) in &responses {
                let mut mock = Mock::given(method("GET")).and(path("/exists"));
                if let Some(range) = range {
                    mock = mock.and(header("range", range));
                }
                mock.respond_with(ResponseTemplate::new(status))
                    .mount(&server)
                    .await;
            }

            let exists = http
                .exists(ExistsRequest {
                    task_id: "test".to_string(),
                    url: format!("{}/exists", server.uri()),
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: None,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            assert_eq!(exists, expected);
        }
    }

    #[tokio::test]
    async fn requests_without_header_are_rejected() {
        install_crypto_provider().unwrap();
        let http = HTTP::new(
            HTTP_SCHEME,
            None,
            1,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();
        let url = "http://127.0.0.1/missing";

        let stat = http
            .stat(StatRequest {
                task_id: "test".to_string(),
                url: url.to_string(),
                http_header: None,
                timeout: Duration::from_secs(5),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await;
        assert!(matches!(stat, Err(Error::InvalidParameter)));

        let get = http
            .get(GetRequest {
                task_id: "test".to_string(),
                piece_id: "test".to_string(),
                url: url.to_string(),
                range: None,
                http_header: None,
                timeout: Duration::from_secs(5),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await;
        assert!(matches!(get, Err(Error::InvalidParameter)));

        let exists = http
            .exists(ExistsRequest {
                task_id: "test".to_string(),
                url: url.to_string(),
                http_header: None,
                timeout: Duration::from_secs(5),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await;
        assert!(matches!(exists, Err(Error::InvalidParameter)));
    }

    #[tokio::test]
    async fn connection_failures_are_reported_per_operation() {
        install_crypto_provider().unwrap();
        let url = format!("{}/file", start_closing_server().await);
        let http = HTTP::new(
            HTTP_SCHEME,
            None,
            0,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();

        let stat = http
            .stat(StatRequest {
                task_id: "test".to_string(),
                url: url.clone(),
                http_header: Some(HeaderMap::new()),
                timeout: Duration::from_secs(5),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await
            .unwrap();
        assert!(!stat.success);
        assert_eq!(stat.http_status_code, None);
        assert_eq!(stat.content_length, None);

        let get = http
            .get(GetRequest {
                task_id: "test".to_string(),
                piece_id: "test".to_string(),
                url: url.clone(),
                range: None,
                http_header: Some(HeaderMap::new()),
                timeout: Duration::from_secs(5),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await
            .unwrap();
        assert!(!get.success);
        assert_eq!(get.http_status_code, None);
        assert!(get.error_message.is_some());

        let exists = http
            .exists(ExistsRequest {
                task_id: "test".to_string(),
                url,
                http_header: Some(HeaderMap::new()),
                timeout: Duration::from_secs(5),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await;
        assert!(matches!(exists, Err(Error::ReqwestMiddlewareError(_))));
    }

    #[tokio::test]
    async fn stat_fails_within_the_connect_timeout_when_the_server_does_not_accept() {
        install_crypto_provider().unwrap();
        let (url, _listener, _streams) = start_full_backlog_server().await;
        let http = HTTP::new(
            HTTP_SCHEME,
            None,
            0,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();

        let started_at = Instant::now();
        let stat = http
            .stat(StatRequest {
                task_id: "test".to_string(),
                url: format!("{url}/file"),
                http_header: Some(HeaderMap::new()),
                timeout: Duration::from_secs(60),
                client_cert: None,
                object_storage: None,
                hdfs: None,
                hugging_face: None,
                model_scope: None,
                open_csg: None,
            })
            .await
            .unwrap();
        let elapsed = started_at.elapsed();
        assert!(!stat.success);
        assert!(
            elapsed < super::DEFAULT_CONNECT_TIMEOUT * 2,
            "elapsed: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn https_requests_trust_the_given_ca_or_skip_verification() {
        install_crypto_provider().unwrap();

        let test_cases: Vec<(Option<&str>, fn(StatResponse), fn(GetResponse<Body>, &str))> = vec![
            (
                Some(CA_CERT),
                |response| assert_eq!(response.http_status_code, Some(StatusCode::OK)),
                |response, body| {
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(body, "OK");
                },
            ),
            (
                Some(WRONG_CA_CERT),
                |response| assert!(!response.success),
                |response, _| assert!(!response.success),
            ),
            (
                None,
                |response| assert_eq!(response.http_status_code, Some(StatusCode::OK)),
                |response, body| {
                    assert_eq!(response.http_status_code, Some(StatusCode::OK));
                    assert_eq!(body, "OK");
                },
            ),
        ];

        let server_url = start_https_server(SERVER_CERT, SERVER_KEY).await;
        let http = HTTP::new(
            HTTPS_SCHEME,
            None,
            1,
            true,
            Duration::from_secs(600),
            true,
            None,
        )
        .unwrap();
        for (ca_pem, expect_stat, expect_get) in test_cases {
            let client_cert = ca_pem.map(|pem| load_certs_from_pem(pem).unwrap());
            let response = http
                .stat(StatRequest {
                    task_id: "test".to_string(),
                    url: server_url.clone(),
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: client_cert.clone(),
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            expect_stat(response);

            let mut response = http
                .get(GetRequest {
                    task_id: "test".to_string(),
                    piece_id: "test".to_string(),
                    url: server_url.clone(),
                    range: None,
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            let body = response.text().await.unwrap();
            expect_get(response, &body);
        }
    }

    #[tokio::test]
    async fn https_requests_verify_the_server_cert_with_tls_client_config() {
        install_crypto_provider().unwrap();

        let now = std::time::SystemTime::now();
        let not_before = (now - Duration::from_secs(86400)).into();
        let not_after = (now + Duration::from_secs(86400 * 30)).into();

        let mut ca_params = rcgen::CertificateParams::default();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        ca_params.not_before = not_before;
        ca_params.not_after = not_after;
        let ca = rcgen::Certificate::from_params(ca_params).unwrap();
        let ca_pem = ca.serialize_pem().unwrap();

        let mut wrong_ca_params = rcgen::CertificateParams::default();
        wrong_ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        wrong_ca_params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        wrong_ca_params.not_before = not_before;
        wrong_ca_params.not_after = not_after;
        let wrong_ca = rcgen::Certificate::from_params(wrong_ca_params).unwrap();
        let wrong_ca_pem = wrong_ca.serialize_pem().unwrap();

        let mut server_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]);
        server_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        server_params.not_before = not_before;
        server_params.not_after = not_after;
        let server_cert = rcgen::Certificate::from_params(server_params).unwrap();
        let server_cert_pem = server_cert.serialize_pem_with_signer(&ca).unwrap();
        let server_key_pem = server_cert.serialize_private_key_pem();

        let test_cases: Vec<(Option<&str>, bool)> = vec![
            (None, true),
            (Some(ca_pem.as_str()), true),
            (Some(wrong_ca_pem.as_str()), false),
        ];

        let server_url = start_https_server(&server_cert_pem, &server_key_pem).await;
        for (ca_pem, success) in test_cases {
            let tls_client_config = ca_pem
                .map(|pem| load_rustls_client_config(load_certs_from_pem(pem).unwrap()).unwrap());
            let http = HTTP::new(
                HTTPS_SCHEME,
                None,
                1,
                true,
                Duration::from_secs(600),
                true,
                tls_client_config,
            )
            .unwrap();

            let response = http
                .stat(StatRequest {
                    task_id: "test".to_string(),
                    url: server_url.clone(),
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: None,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            assert_eq!(response.success, success);

            let response = http
                .get(GetRequest {
                    task_id: "test".to_string(),
                    piece_id: "test".to_string(),
                    url: server_url.clone(),
                    range: None,
                    http_header: Some(HeaderMap::new()),
                    timeout: Duration::from_secs(5),
                    client_cert: None,
                    object_storage: None,
                    hdfs: None,
                    hugging_face: None,
                    model_scope: None,
                    open_csg: None,
                })
                .await
                .unwrap();
            assert_eq!(response.success, success);
        }
    }

    #[test]
    fn make_request_headers_fills_defaults_without_overriding() {
        install_crypto_provider().unwrap();

        let test_cases: Vec<(
            Option<Vec<(&'static str, &'static str)>>,
            HeaderMap,
            Option<Range>,
            fn(Result<()>, &HeaderMap),
        )> = vec![
            (None, HeaderMap::new(), None, |result, headers| {
                assert!(result.is_ok());
                assert_eq!(
                    headers.get(USER_AGENT).unwrap(),
                    HeaderValue::from_static(DEFAULT_USER_AGENT)
                );
            }),
            (
                None,
                HeaderMap::from_iter([(
                    HeaderName::from_static("user-agent"),
                    HeaderValue::from_static("custom-agent/1.0"),
                )]),
                None,
                |result, headers| {
                    assert!(result.is_ok());
                    assert_eq!(
                        headers.get(USER_AGENT).unwrap(),
                        HeaderValue::from_static("custom-agent/1.0")
                    );
                },
            ),
            (
                None,
                HeaderMap::new(),
                Some(Range {
                    start: 1,
                    length: 100,
                }),
                |result, headers| {
                    assert!(result.is_ok());
                    assert_eq!(
                        headers.get(RANGE).unwrap(),
                        HeaderValue::from_static("bytes=1-100")
                    );
                },
            ),
            (
                Some(vec![
                    ("X-Custom-Header", "custom-value"),
                    ("Authorization", "Bearer token123"),
                ]),
                HeaderMap::new(),
                None,
                |result, headers| {
                    assert!(result.is_ok());
                    assert_eq!(
                        headers.get("X-Custom-Header").unwrap(),
                        HeaderValue::from_static("custom-value")
                    );
                    assert_eq!(
                        headers.get("Authorization").unwrap(),
                        HeaderValue::from_static("Bearer token123")
                    );
                    assert_eq!(
                        headers.get(USER_AGENT).unwrap(),
                        HeaderValue::from_static(DEFAULT_USER_AGENT)
                    );
                },
            ),
            (
                Some(vec![
                    ("X-Custom-Header", "custom-value"),
                    ("Authorization", "Bearer token123"),
                ]),
                HeaderMap::from_iter([
                    (
                        HeaderName::from_static("x-custom-header"),
                        HeaderValue::from_static("original-value"),
                    ),
                    (
                        HeaderName::from_static("authorization"),
                        HeaderValue::from_static("Bearer original"),
                    ),
                ]),
                None,
                |result, headers| {
                    assert!(result.is_ok());
                    assert_eq!(
                        headers.get("X-Custom-Header").unwrap(),
                        HeaderValue::from_static("original-value")
                    );
                    assert_eq!(
                        headers.get("Authorization").unwrap(),
                        HeaderValue::from_static("Bearer original")
                    );
                },
            ),
            (
                Some(vec![("Invalid Header Name", "value")]),
                HeaderMap::new(),
                None,
                |result, _| assert!(result.is_err()),
            ),
            (
                Some(vec![("X-Custom-Header", "value\nwith\nnewlines")]),
                HeaderMap::new(),
                None,
                |result, _| assert!(result.is_err()),
            ),
        ];

        for (custom_headers, mut headers, range, expect) in test_cases {
            let request_header = custom_headers.map(|custom_headers| {
                custom_headers
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect()
            });
            let http = HTTP::new(
                HTTP_SCHEME,
                request_header,
                1,
                true,
                Duration::from_secs(600),
                true,
                None,
            )
            .unwrap();

            let result = http.make_request_headers(&mut headers, range);
            expect(result, &headers);
        }
    }

    #[tokio::test]
    async fn get_caches_absolute_307_locations_until_ttl_expires() {
        install_crypto_provider().unwrap();

        let test_cases: Vec<(bool, Duration, fn(&str) -> String, Duration, u64)> = vec![
            (
                true,
                Duration::from_secs(600),
                |uri| format!("{uri}/target"),
                Duration::ZERO,
                1,
            ),
            (
                true,
                Duration::from_secs(600),
                |_| "/target".to_string(),
                Duration::ZERO,
                2,
            ),
            (
                true,
                Duration::from_secs(1),
                |uri| format!("{uri}/target"),
                Duration::from_secs(2),
                2,
            ),
            (
                false,
                Duration::from_secs(600),
                |uri| format!("{uri}/target"),
                Duration::ZERO,
                2,
            ),
        ];

        for (enable_cache, ttl, location, wait, expected_redirect_requests) in test_cases {
            let server = MockServer::start().await;
            let location = location(&server.uri());
            Mock::given(method("GET"))
                .and(path("/target"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_string("target content")
                        .insert_header("Content-Type", "text/plain"),
                )
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/redirect"))
                .respond_with(
                    ResponseTemplate::new(307).insert_header("Location", location.as_str()),
                )
                .expect(expected_redirect_requests)
                .mount(&server)
                .await;

            let http = HTTP::new(HTTP_SCHEME, None, 1, enable_cache, ttl, true, None).unwrap();
            let url = format!("{}/redirect", server.uri());
            for _ in 0..2 {
                let mut response = http
                    .get(GetRequest {
                        task_id: "test".to_string(),
                        piece_id: "test".to_string(),
                        url: url.clone(),
                        range: None,
                        http_header: Some(HeaderMap::new()),
                        timeout: Duration::from_secs(5),
                        client_cert: None,
                        object_storage: None,
                        hdfs: None,
                        hugging_face: None,
                        model_scope: None,
                        open_csg: None,
                    })
                    .await
                    .unwrap();
                assert_eq!(response.http_status_code, Some(StatusCode::OK));
                assert_eq!(response.text().await.unwrap(), "target content");

                tokio::time::sleep(wait).await;
            }

            server.verify().await;
        }
    }

    #[tokio::test]
    async fn get_falls_back_to_the_original_url_when_the_cached_redirect_is_rejected() {
        install_crypto_provider().unwrap();

        let test_cases = vec![
            (401, 1, StatusCode::OK),
            (403, 1, StatusCode::OK),
            (404, 1, StatusCode::OK),
            (416, 0, StatusCode::RANGE_NOT_SATISFIABLE),
        ];

        for (rejected_status, expected_fallback_requests, expected_status) in test_cases {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/expired"))
                .respond_with(ResponseTemplate::new(200).set_body_string("target content"))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/expired"))
                .respond_with(ResponseTemplate::new(rejected_status))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/target"))
                .respond_with(ResponseTemplate::new(200).set_body_string("target content"))
                .expect(expected_fallback_requests)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/redirect"))
                .respond_with(
                    ResponseTemplate::new(307)
                        .insert_header("Location", format!("{}/expired", server.uri()).as_str()),
                )
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/redirect"))
                .respond_with(
                    ResponseTemplate::new(307)
                        .insert_header("Location", format!("{}/target", server.uri()).as_str()),
                )
                .expect(expected_fallback_requests)
                .mount(&server)
                .await;

            let http = HTTP::new(
                HTTP_SCHEME,
                None,
                1,
                true,
                Duration::from_secs(600),
                true,
                None,
            )
            .unwrap();
            let url = format!("{}/redirect", server.uri());
            for expected_status in [StatusCode::OK, expected_status] {
                let response = http
                    .get(GetRequest {
                        task_id: "test".to_string(),
                        piece_id: "test".to_string(),
                        url: url.clone(),
                        range: None,
                        http_header: Some(HeaderMap::new()),
                        timeout: Duration::from_secs(5),
                        client_cert: None,
                        object_storage: None,
                        hdfs: None,
                        hugging_face: None,
                        model_scope: None,
                        open_csg: None,
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    response.http_status_code,
                    Some(expected_status),
                    "rejected status: {rejected_status}"
                );
            }

            server.verify().await;
        }
    }

    #[tokio::test]
    async fn stat_falls_back_to_the_original_url_when_the_cached_redirect_is_rejected() {
        install_crypto_provider().unwrap();

        let test_cases = vec![
            (401, 1, StatusCode::OK),
            (403, 1, StatusCode::OK),
            (404, 1, StatusCode::OK),
            (416, 0, StatusCode::RANGE_NOT_SATISFIABLE),
        ];

        for (rejected_status, expected_fallback_requests, expected_status) in test_cases {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/expired"))
                .respond_with(ResponseTemplate::new(200).set_body_string("target content"))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/expired"))
                .respond_with(ResponseTemplate::new(rejected_status))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/target"))
                .respond_with(ResponseTemplate::new(200).set_body_string("target content"))
                .expect(expected_fallback_requests)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/redirect"))
                .respond_with(
                    ResponseTemplate::new(307)
                        .insert_header("Location", format!("{}/expired", server.uri()).as_str()),
                )
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/redirect"))
                .respond_with(
                    ResponseTemplate::new(307)
                        .insert_header("Location", format!("{}/target", server.uri()).as_str()),
                )
                .expect(expected_fallback_requests)
                .mount(&server)
                .await;

            let http = HTTP::new(
                HTTP_SCHEME,
                None,
                1,
                true,
                Duration::from_secs(600),
                true,
                None,
            )
            .unwrap();
            let url = format!("{}/redirect", server.uri());
            for expected_status in [StatusCode::OK, expected_status] {
                let response = http
                    .stat(StatRequest {
                        task_id: "test".to_string(),
                        url: url.clone(),
                        http_header: Some(HeaderMap::new()),
                        timeout: Duration::from_secs(5),
                        client_cert: None,
                        object_storage: None,
                        hdfs: None,
                        hugging_face: None,
                        model_scope: None,
                        open_csg: None,
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    response.http_status_code,
                    Some(expected_status),
                    "rejected status: {rejected_status}"
                );
            }

            server.verify().await;
        }
    }

    #[test]
    fn remove_sensitive_headers_strips_credentials_across_origins() {
        let test_cases = vec![
            ("http://example.com/a", "http://example.com/b", 6),
            ("http://example.com:80/a", "http://example.com/b", 6),
            ("http://other.example.com/a", "http://example.com/b", 1),
            ("http://example.com:8080/a", "http://example.com/b", 1),
            ("https://example.com/a", "http://example.com/b", 1),
        ];

        for (next, previous, expected_len) in test_cases {
            let mut headers = HeaderMap::from_iter([
                (
                    HeaderName::from_static("authorization"),
                    HeaderValue::from_static("Bearer token"),
                ),
                (
                    HeaderName::from_static("cookie"),
                    HeaderValue::from_static("session=1"),
                ),
                (
                    HeaderName::from_static("cookie2"),
                    HeaderValue::from_static("legacy=1"),
                ),
                (
                    HeaderName::from_static("proxy-authorization"),
                    HeaderValue::from_static("Basic abc"),
                ),
                (
                    HeaderName::from_static("www-authenticate"),
                    HeaderValue::from_static("Basic"),
                ),
                (
                    HeaderName::from_static("x-custom"),
                    HeaderValue::from_static("kept"),
                ),
            ]);
            remove_sensitive_headers(
                &mut headers,
                &Url::parse(next).unwrap(),
                &Url::parse(previous).unwrap(),
            );
            assert_eq!(headers.len(), expected_len);
            assert_eq!(headers.get("x-custom").unwrap(), "kept");
        }
    }
}
