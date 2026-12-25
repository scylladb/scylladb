add_scylla_test(audit_rule_test
  KIND SEASTAR
  LIBRARIES audit)
add_scylla_test(auth_passwords_test
  KIND SEASTAR
  LIBRARIES auth)
add_scylla_test(auth_resource_test
  KIND BOOST)
add_scylla_test(cql_auth_syntax_test
  KIND BOOST
  LIBRARIES cql3)
add_scylla_test(service_level_controller_test
  KIND SEASTAR)
add_scylla_test(ldap_connection_test
  KIND SEASTAR)
add_scylla_test(ldap_role_manager_test
  KIND SEASTAR)
add_scylla_test(saslauthd_authenticator_test
  KIND SEASTAR)
