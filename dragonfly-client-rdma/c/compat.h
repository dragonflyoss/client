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

#ifndef DRAGONFLY_RDMA_COMPAT_H
#define DRAGONFLY_RDMA_COMPAT_H

#include <rdma/fabric.h>
#include <stdint.h>

/* The shim requests the 1.17 ABI. Libfabric 2.x headers warn on the old
 * names, but providers can still return these bits to 1.x applications. */
#define D7Y_FI_MR_BASIC (1 << 0)
#define D7Y_FI_MR_SCALABLE (1 << 1)
#define D7Y_FI_LOCAL_MR (UINT64_C(1) << 55)

#if FI_MAJOR_VERSION < 2
_Static_assert(D7Y_FI_MR_BASIC == FI_MR_BASIC, "unexpected FI_MR_BASIC bit");
_Static_assert(D7Y_FI_MR_SCALABLE == FI_MR_SCALABLE, "unexpected FI_MR_SCALABLE bit");
_Static_assert(D7Y_FI_LOCAL_MR == FI_LOCAL_MR, "unexpected FI_LOCAL_MR bit");
#endif

#endif
