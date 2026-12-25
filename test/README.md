Scylla in-source tests.

For details on how to run the tests, see [docs/dev/testing.md](../docs/dev/testing.md)

A test, be it in Python, CQL or C++, is in the directory of the feature that it
is about, such as tablets/, mv/, auth/ or cql/. features.yaml lists the
features. How a test gets its servers doesn't matter for its place: each test
file says that itself, in its `pytestmark`. If a file fits an existing feature,
add it there.

Tests elsewhere:

perf, manual - benchmarks and tests in C++ that test.py does not run
cluster/dtest - tests ported from scylla-dtest, with their harness
cql/cassandra\_tests - tests translated from Cassandra's unit tests
scylla\_gdb - tests for the scylla-gdb.py helper script
dist\_test - tests for the scripts in dist/
pylib\_test - tests of the test framework itself

What tests share:

lib - utils and libraries in C++
boost - the main file of the executable that many C++ tests are built into, and
headers that several C++ tests share
ldap - the header that the LDAP tests in auth share
pylib - the test framework and libraries in Python
cqlpy - fixtures and utils for tests that send CQL to one server, and scripts
that run these tests on old releases or on Cassandra
alternator, rest\_api - the same for the DynamoDB API and for Scylla's REST API,
next to their tests
cluster - fixtures and utils for tests that set up clusters and add/remove nodes
resource - data files

renames.csv has the old and the new path of each file that moved to the
directory of its feature.
