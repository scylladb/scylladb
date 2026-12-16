/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module scylla:streaming.stream_fwd;

import :utils.serialization;
import :utils.UUID;

export {

namespace streaming {

extern "C++" class stream_event_handler;
extern "C++" class stream_manager;
extern "C++" class stream_result_future;
extern "C++" class stream_session;
extern "C++" class stream_state;

using plan_id = utils::tagged_uuid<struct plan_id_tag>;

} // namespace streaming

namespace service {

using session_id = utils::tagged_uuid<struct session_id_tag>;

}

} // export
