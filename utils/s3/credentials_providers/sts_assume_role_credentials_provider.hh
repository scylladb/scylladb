/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
#include "aws_credentials_provider_chain.hh"

namespace aws {

/*
 * Credentials provider for STS Assume Role. AssumeRole is signed with the credentials of source_chain.
 */
class sts_assume_role_credentials_provider final : public aws_credentials_provider {
public:
    sts_assume_role_credentials_provider(const std::string& _host, unsigned _port, bool _is_secured,
            aws_credentials_provider_chain source_chain, retry_strategy_factory retry_factory, const std::string& _role_arn = {}); // For tests
    sts_assume_role_credentials_provider(const std::string& _region, const std::string& _role_arn, aws_credentials_provider_chain source_chain);
    [[nodiscard]] const char* get_name() const override { return "sts_assume_role_credentials_provider"; }

protected:
    seastar::future<> reload() override;

private:
    seastar::future<> update_credentials();
    s3::aws_credentials parse_creds(seastar::sstring& body);

    std::string sts_host;
    std::string region;
    std::string role_arn;
    unsigned port{443};
    // The longest session STS grants a role whose MaxSessionDuration was not raised; asking for more fails AssumeRole.
    static constexpr unsigned session_duration{3600};
    bool is_secured{true};
    aws_credentials_provider_chain _source_chain;
    retry_strategy_factory _retry_factory;
};

} // namespace aws
