# Scylla unit tests using C++ and the Boost test framework

Scylla's unit tests written in C++ are the `*_test.cc` files in the
directories of the features that they are about, such as test/storage, or
test/core for those of no feature. This directory has the main file of
`combined_tests`, the executable that many of them are built into, and the
headers that several of them share.

But for a few with a `main()` of their own, they use the Boost.Test
framework. These unit tests come in three flavors:

1. Some simple tests that check stand-alone C++ functions or classes use
   Boost's `BOOST_AUTO_TEST_CASE`.

2. Some tests require Seastar features, and need to be declared with Seastar's
   extensions to Boost.Test, namely `SEASTAR_TEST_CASE`.

3. Even more elaborate tests require not just a functioning Seastar environment
   but also a complete (or partial) Scylla environment. Those tests use the
   `do_with_cql_env()` or `do_with_cql_env_thread()` function to set up a
   mostly-functioning environment behaving like a single-node Scylla, in
   which the test can run.

While we have many tests of the third flavor, writing new tests of this
type should be reserved to *white box* tests - tests where it is necessary
to inspect or control Scylla internals that do not have user-facing APIs
such as CQL. In contrast, black-box tests - tests that **can** be written
only using user-facing APIs, should be written in one of newer test frameworks
that we offer - in Python, using the CQL API (see test/cqlpy/README.md), the
DynamoDB API (see test/alternator/README.md) or, if more than one Scylla node
is needed for a test, the `manager` fixture (see docs/dev/testing.md), or in
a `.cql` file with textual CQL commands.

# Running tests

Because these are C++ tests, they need to be compiled before running.
A test file like test/storage/sstable_test.cc has an executable of its own,
which you compile with a command like
```
ninja build/dev/test/storage/sstable_test
```
Others, like test/storage/row_cache_test.cc, are listed in configure.py as
sources of `combined_tests`:
```
ninja build/dev/test/boost/combined_tests
```
You can also use `ninja dev-test` to build _all_ C++ tests, or use
`ninja deb-build` to build the C++ tests and also the full Scylla executable
(however, note that full Scylla executable isn't needed to run Boost tests).

Replace "dev" by "debug" or "release" in the examples above and below to
use the "debug" build mode (which, importantly, compiles the test with
ASAN and UBSAN enabling on and helps catch difficult-to-catch use-after-free
bugs) or the "release" build mode (optimized for run speed).

To run an entire test file `row_cache_test`, including all its test
functions, use a command like:
```
build/dev/test/boost/combined_tests -t row_cache_test -- -c1 -m1G 
```

to run a single test function `test_reproduce_18045()` from the longer test
file, use a command like:
```
build/dev/test/boost/combined_tests -t row_cache_test/test_reproduce_18045 -- -c1 -m1G 
```

In these command lines, the parameters before the `--` are passed to
Boost.Test, while the parameters after the `--` are passed to the test code,
and in particular to Seastar. In this example Seastar is asked to run on one
CPU (`-c1`) and use 1G of memory (`-m1G`) instead of hogging the entire
machine. The Boost.Test option `-t row_cache_test/test_reproduce_18045` asks it
to run just this one test function instead of all the test functions in the
executable.

Unfortunately, interrupting a running test with control-C while doesn't
work. This is a known bug (#5696). Kill a test with SIGKILL (`-9`) if you
need to kill it while it's running.

Boost tests can also be run using test.py - which is a script that provides
a uniform way to run all tests in scylladb.git - C++ tests, Python tests,
etc.

## Execution with pytest

To run all tests of a directory with pytest execute 
```bash
pytest test/storage
```

To execute all tests in one file, provide the path to the source filename as a parameter
```bash
pytest test/cql/aggregate_fcts_test.cc
```
Since it's a normal path, autocompletion works in the terminal out of the box.

To execute only one test function, provide the path to the source file and function name
```bash
pytest --mode dev test/cql/aggregate_fcts_test.cc::test_aggregate_avg
```

To provide a specific mode, use the next parameter `--mode dev`,
if parameter isn't provided pytest tries to use `ninja mode_list` to find out the compiled modes.

Parallel execution is controlled by `pytest-xdist` and the parameter `-n auto`.
This command starts tests with the number of workers equal to CPU cores.
The useful command to discover the tests in the file or directory is 
```bash
pytest --collect-only -q --mode dev test/cql/aggregate_fcts_test.cc
```
That will return all test functions in the file.
To execute only one function from the test, you can invoke the output from the previous command.
However, suffix for mode should be skipped.
For example,
output shows in the terminal something like this `test/cql/aggregate_fcts_test.cc::test_aggregate_avg.dev`.
So to execute this specific test function, please use the next command 
```bash
pytest --mode dev test/cql/aggregate_fcts_test.cc::test_aggregate_avg
```

# Writing tests

Because of the large build time and build size of each separate test
executable, it is recommended to put test functions into relatively large
source files. But not too large - to keep compilation time of a single
source file (during development) at reasonable levels.

When adding a new source file, put it in the directory of its feature, and
don't forget to list it in configure.py and also in the CMakeLists.txt of that
directory, or of test/boost if it is built into `combined_tests`. The former is
needed by our CI, but the latter is preferred by some developers.
