/*
 * Copyright (C) 2018-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <unordered_map>
#include "utils/config_file.hh"

namespace encryption {

class encryption_config : public utils::config_file {
public:
    encryption_config();

    typedef std::unordered_map<sstring, string_map> string_string_map;

    named_value<sstring> system_key_directory;
    named_value<bool> config_encryption_active;
    named_value<sstring> config_encryption_key_name;
    named_value<string_map> system_info_encryption;
    named_value<string_string_map> kmip_hosts;
    named_value<string_string_map> kms_hosts;
    named_value<string_string_map> gcp_hosts;
    named_value<string_string_map> azure_hosts;
    named_value<string_map> user_info_encryption;
    named_value<bool> allow_per_table_encryption;
};

}

extern template struct utils::config_file::named_value<encryption::encryption_config::string_string_map>;
