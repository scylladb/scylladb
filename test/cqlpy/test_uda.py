# -*- coding: utf-8 -*-
# Copyright 2021-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for user-defined aggregates (UDA)
#############################################################################

import pytest
import re
from cassandra.protocol import InvalidRequest, ConfigurationException
from .util import unique_name, new_test_keyspace, new_test_table, new_function, new_aggregate, new_type, is_scylla

# Test that computing an average by hand works the same as
# the built-in function
def test_custom_avg(scylla_only, cql, test_keyspace):
    schema = 'id bigint primary key'
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(8):
            cql.execute(f"INSERT INTO {table} (id) VALUES ({10**i})")
        avg_partial_body = "(state tuple<bigint, bigint>, val bigint) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state[1] + val, state[2] + 1}'"
        div_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1]//state[2]'"
        with new_function(cql, test_keyspace, avg_partial_body) as avg_partial, new_function(cql, test_keyspace, div_body) as div_fun:
            custom_avg_body = f"(bigint) SFUNC {avg_partial} STYPE tuple<bigint, bigint> FINALFUNC {div_fun} INITCOND (0,0)"
            with new_aggregate(cql, test_keyspace, custom_avg_body) as custom_avg:
                custom_res = [row for row in cql.execute(f"SELECT {test_keyspace}.{custom_avg}(id) AS result FROM {table}")]
                avg_res = [row for row in cql.execute(f"SELECT avg(id) AS result FROM {table}")]
                assert custom_res == avg_res

# Test that computing an aggregate which takes 2 parameters works fine.
# In this case - it's a simple map literal builder.
def test_map_literal_builder(scylla_only, cql, test_keyspace):
    schema = 'id int, k text, val int, primary key (id, k)'
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(8):
            cql.execute(f"INSERT INTO {table} (id, k, val) VALUES (0, '{chr(ord('a') + i)}', {i})")
        map_literal_partial_body = "(state text, id text, val int) RETURNS NULL ON NULL INPUT RETURNS text LANGUAGE lua AS 'return state..id..\":\"..tostring(val)..\",\"'"
        finish_body = "(state text) CALLED ON NULL INPUT RETURNS text LANGUAGE lua AS 'return state..\"}\"'"
        with new_function(cql, test_keyspace, map_literal_partial_body) as map_literal_partial, new_function(cql, test_keyspace, finish_body) as finish_fun:
            map_literal_body = f"(text, int) SFUNC {map_literal_partial} STYPE text FINALFUNC {finish_fun} INITCOND '{{'"
            with new_aggregate(cql, test_keyspace, map_literal_body) as map_literal:
                map_res = [row for row in cql.execute(f"SELECT {test_keyspace}.{map_literal}(k, val) AS result FROM {table}")]
                assert len(map_res) == 1 and map_res[0].result == '{a:0,b:1,c:2,d:3,e:4,f:5,g:6,h:7,}'

# Test that the state function and final function must exist and have correct signatures
def test_wrong_sfunc_or_ffunc(scylla_only, cql, test_keyspace):
    avg_partial_body = "(state tuple<bigint, text>, val bigint) CALLED ON NULL INPUT RETURNS tuple<bigint, text> LANGUAGE lua AS 'return {state[1] + val, \"hello\"}'"
    correct_avg_partial_body = "(state tuple<bigint, bigint>, val bigint) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state[1] + val, state[2]+1}'"
    partial_invalid_state_body = "(state tuple<bigint, bigint>, val bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1] + val'"
    div_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1]//state[2]'"
    div_body2 = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS float LANGUAGE lua AS 'return state[1]/state[2]'"
    with new_function(cql, test_keyspace, avg_partial_body) as avg_partial, new_function(cql, test_keyspace, div_body) as div_fun, new_function(cql, test_keyspace, div_body2) as div_fun2:
      with new_function(cql, test_keyspace, correct_avg_partial_body) as correct_avg_partial, new_function(cql, test_keyspace, partial_invalid_state_body) as inv_state_fun:
        custom_avg_body = f"(bigint) SFUNC {avg_partial} STYPE tuple<bigint, bigint> FINALFUNC {div_fun} INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="not found"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")
        custom_avg_body = f"(bigint) SFUNC {avg_partial} STYPE tuple<bigint, bigint> FINALFUNC {div_fun2} INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="not found"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")
        custom_avg_body = f"(bigint) SFUNC i_do_not_exist STYPE tuple<bigint, bigint> FINALFUNC {div_fun2} INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="not found"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")
        custom_avg_body = f"(bigint) SFUNC {correct_avg_partial} STYPE tuple<bigint, bigint> FINALFUNC i_do_not_exist_either INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="not found"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")
        custom_avg_body = f"(bigint) SFUNC {inv_state_fun} STYPE tuple<bigint, bigint> FINALFUNC {div_fun} INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="doesn't return state"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")

# Test that dropping the state function, reduce function or the final function is not allowed if it's used by an aggregate
def test_drop_sfunc_reducefunc_or_ffunc(scylla_only, cql, test_keyspace):
    avg_partial_body = "(state tuple<bigint, bigint>, val bigint) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state[1] + val, state[2] + 1}'"
    avg_reduce_body = "(state1 tuple<bigint, bigint>, state2 tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state1[1] + state2[1], state1[2] + state2[2]}'"
    div_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1]//state[2]'"
    with new_function(cql, test_keyspace, avg_partial_body, args="tuple<bigint, bigint>, bigint") as avg_partial,\
         new_function(cql, test_keyspace, avg_reduce_body, args="tuple<bigint, bigint>, tuple<bigint, bigint>") as avg_reduce,\
         new_function(cql, test_keyspace, div_body, args="tuple<bigint, bigint>") as div_fun:
        custom_avg_body = f"(bigint) SFUNC {avg_partial} STYPE tuple<bigint, bigint> REDUCEFUNC {avg_reduce} FINALFUNC {div_fun} INITCOND (0,0)"
        with new_aggregate(cql, test_keyspace, custom_avg_body) as custom_avg:
            with pytest.raises(InvalidRequest, match="it is used"):
                cql.execute(f"DROP FUNCTION {test_keyspace}.{avg_partial}")
            with pytest.raises(InvalidRequest, match="it is used"):
                cql.execute(f"DROP FUNCTION {test_keyspace}.{avg_reduce}")
            with pytest.raises(InvalidRequest, match="it is used"):
                cql.execute(f"DROP FUNCTION {test_keyspace}.{div_fun}")
            avg_partial_body2 = "(state bigint, val bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return 42'"
            div_body2 = "(state bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return 4'"
            with new_function(cql, test_keyspace, avg_partial_body2, avg_partial, "bigint, bigint"),\
                 new_function(cql, test_keyspace, avg_partial_body2, avg_reduce, "bigint, bigint"),\
                 new_function(cql, test_keyspace, div_body2, div_fun, "bigint"):
                with pytest.raises(InvalidRequest, match="There are multiple"):
                    cql.execute(f"DROP FUNCTION {test_keyspace}.{avg_partial}")
                with pytest.raises(InvalidRequest, match="There are multiple"):
                    cql.execute(f"DROP FUNCTION {test_keyspace}.{avg_reduce}")
                with pytest.raises(InvalidRequest, match="There are multiple"):
                    cql.execute(f"DROP FUNCTION {test_keyspace}.{div_fun}")
                with pytest.raises(InvalidRequest, match="it is used"):
                    cql.execute(f"DROP FUNCTION {test_keyspace}.{avg_partial}(tuple<bigint, bigint>, bigint)")
                with pytest.raises(InvalidRequest, match="it is used"):
                    cql.execute(f"DROP FUNCTION {test_keyspace}.{avg_reduce}(tuple<bigint, bigint>, tuple<bigint, bigint>)")
                with pytest.raises(InvalidRequest, match="it is used"):
                    cql.execute(f"DROP FUNCTION {test_keyspace}.{div_fun}(tuple<bigint, bigint>)")

# Test that CREATE OR REPLACE FUNCTION can't change the return type of a
# function used by an aggregate, even to a compatible type (ascii to text).
# The aggregate's state type must be exactly its state function's return
# type, and an aggregate whose state function returns a different type
# would fail to load from the schema tables (e.g., after a restart).
# Cassandra allows this change, because it doesn't store the state type
# separately from the state function.
def test_replace_sfunc_return_type(scylla_only, cql, test_keyspace):
    concat_body = "(state ascii, val ascii) CALLED ON NULL INPUT RETURNS ascii LANGUAGE lua AS 'return state .. val'"
    concat_body2 = "(state ascii, val ascii) CALLED ON NULL INPUT RETURNS text LANGUAGE lua AS 'return state .. val'"
    with new_function(cql, test_keyspace, concat_body) as concat:
        with new_aggregate(cql, test_keyspace, f"(ascii) SFUNC {concat} STYPE ascii INITCOND ''"):
            # Check that the return type can't change while the aggregate
            # uses the function
            with pytest.raises(InvalidRequest, match='used by user-defined aggregate'):
                cql.execute(f'CREATE OR REPLACE FUNCTION {test_keyspace}.{concat} {concat_body2}')
            # Check that replacing just the body is still allowed
            cql.execute(f'CREATE OR REPLACE FUNCTION {test_keyspace}.{concat} {concat_body}')
        # Check that without the aggregate, the compatible return type is
        # allowed
        cql.execute(f'CREATE OR REPLACE FUNCTION {test_keyspace}.{concat} {concat_body2}')

# Test that the state function takes a correct number of arguments - the state and the new input
def test_incorrect_state_func(scylla_only, cql, test_keyspace):
    avg_partial_body = "(state tuple<bigint, bigint>, val bigint, redundant int) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state[1] + val, state[2] + 1}'"
    div_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1]//state[2]'"
    with new_function(cql, test_keyspace, avg_partial_body) as avg_partial, new_function(cql, test_keyspace, div_body) as div_fun:
        custom_avg_body = f"(bigint) SFUNC {avg_partial} STYPE tuple<bigint, bigint> FINALFUNC {div_fun} INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="State function .* not found"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")
    avg2_partial_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS tuple<bigint, bigint> LANGUAGE lua AS 'return {state[1] + 42, state[2] + 1}'"
    div_body = "(state tuple<bigint, bigint>) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state[1]//state[2]'"
    with new_function(cql, test_keyspace, avg2_partial_body) as avg2_partial, new_function(cql, test_keyspace, div_body) as div_fun:
        custom_avg_body = f"(bigint) SFUNC {avg2_partial} STYPE tuple<bigint, bigint> FINALFUNC {div_fun} INITCOND (0,0)"
        with pytest.raises(InvalidRequest, match="State function .* not found"):
            cql.execute(f"CREATE AGGREGATE {test_keyspace}.{unique_name()} {custom_avg_body}")

# Test that UDA works without final function and returns accumulator then
def test_no_final_func(scylla_only, cql, test_keyspace):
    schema = "id int primary key"
    sum_partial_body = "(acc int, val int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE lua AS 'return acc + val'"
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(5):
            cql.execute(f"INSERT INTO {table} (id) VALUES ({i})")
        with new_function(cql, test_keyspace, sum_partial_body) as sum_partial:
            custom_sum_body = f"(int) SFUNC {sum_partial} STYPE int INITCOND 0"
            with new_aggregate(cql, test_keyspace, custom_sum_body) as custom_sum:
                custom_res = cql.execute(f"SELECT {custom_sum}(id) AS result FROM {table}").one()
                avg_res = cql.execute(f"SELECT sum(id) AS result FROM {table}").one()
                assert custom_res == avg_res

# Test that UDA works without initcond and inits acc as null
def test_no_initcond(scylla_only, cql, test_keyspace):
    rows = 5
    schema = "id int primary key"
    # This aggregate will return `1000 - #rows` if there is no initcond and `initcond - #rows` otherwise
    state_body = "(acc int, val int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'if acc == null then return 999 else return acc - 1 end'"
    final_body = "(acc int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return acc'"
    with new_test_table(cql, test_keyspace, schema) as table:
        for i in range(rows):
            cql.execute(f"INSERT INTO {table} (id) VALUES ({i})")
        with new_function(cql, test_keyspace, state_body) as state_func, new_function(cql, test_keyspace, final_body) as final_func:
            aggr_body = f"(int) SFUNC {state_func} STYPE int FINALFUNC {final_func}"
            with new_aggregate(cql, test_keyspace, aggr_body) as aggr_func:
                result = cql.execute(f"SELECT {aggr_func}(id) AS result FROM {table}").one()
                assert result.result == (1000 - rows)

# Test if reduce function is assigned to UDA
def test_reduce_function(scylla_only, cql, test_keyspace):
    row_body = "(acc bigint, val int) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return acc+val'"
    reduce_body = "(acc1 bigint, acc2 bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return acc1+acc2'"
    final_body = "(acc bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return -acc'"

    with new_function(cql, test_keyspace, row_body) as row_f:
        with new_function(cql, test_keyspace, reduce_body) as reduce_f:
            with new_function(cql, test_keyspace, final_body) as final_f:
                aggr_body = f"(int) SFUNC {row_f} STYPE bigint REDUCEFUNC {reduce_f} FINALFUNC {final_f} INITCOND 0"
                with new_aggregate(cql, test_keyspace, aggr_body) as aggr_f:
                    result = cql.execute(f"SELECT aggregate_name, reduce_func, state_type FROM system_schema.scylla_aggregates WHERE keyspace_name = '{test_keyspace}' AND aggregate_name = '{aggr_f}' AND argument_types = ['int']").one()
                    assert result == (aggr_f, reduce_f, 'bigint')

def test_collection_initcond(scylla_only, cql, test_keyspace):
    schema = "id int primary key"
    row_body = "(acc list<int>, val int) RETURNS NULL ON NULL INPUT RETURNS list<int> LANGUAGE lua AS 'table.insert(acc, val); return acc'"
    final_body = "(acc list<int>) RETURNS NULL ON NULL INPUT RETURNS list<int> LANGUAGE lua AS 'table.sort(acc); return acc'"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"INSERT INTO {table} (id) VALUES (5)")
        cql.execute(f"INSERT INTO {table} (id) VALUES (3)")
        cql.execute(f"INSERT INTO {table} (id) VALUES (8)")
        cql.execute(f"INSERT INTO {table} (id) VALUES (2)")
        with new_function(cql, test_keyspace, row_body) as row_f:
            with new_function(cql, test_keyspace, final_body) as final_f:
                aggr_body = f"(int) SFUNC {row_f} STYPE list<int> finalfunc {final_f} INITCOND [6,12,9,7,4,1]"
                with new_aggregate(cql, test_keyspace, aggr_body) as aggr_f:
                    result = cql.execute(f"SELECT {aggr_f}(id) AS result FROM {table}").one()
                    assert result.result == [1,2,3,4,5,6,7,8,9,12]

def test_nested_collection_initcond(scylla_only, cql, test_keyspace):
    with new_type(cql, test_keyspace, "(a int, b int)") as typ:
        schema = "id tuple<int,int,int> primary key"
        row_body = f"""(acc frozen<list<set<{typ}>>>, val tuple<int,int,int>) RETURNS NULL ON NULL INPUT RETURNS frozen<list<set<{typ}>>> LANGUAGE lua AS '
        while acc[val[1]] == nil do
            table.insert(acc, {{}});
        end
        acc[val[1]][{{a=val[2], b=val[3]}}] = true;
        return acc'"""
        final_body = f"""(acc frozen<list<set<{typ}>>>) RETURNS NULL ON NULL INPUT RETURNS list<double> LANGUAGE lua AS '
        local ret = {{}}
        for i, k in ipairs(acc) do
            ret[i] = 0.0;
            siz = 0;
            for x, v in pairs(k) do
                ret[i] = ret[i] + x.a * x.b;
                siz = siz + x.b;
            end
            if siz > 0 then
                ret[i] = ret[i] / siz;
            else
                ret[i] = 0;
            end
        end
        return ret '"""
        with new_test_table(cql, test_keyspace, schema) as table:
                cql.execute(f"INSERT INTO {table} (id) VALUES ((1,2,3))")
                cql.execute(f"INSERT INTO {table} (id) VALUES ((1,3,4))")
                cql.execute(f"INSERT INTO {table} (id) VALUES ((2,2,3))")
                cql.execute(f"INSERT INTO {table} (id) VALUES ((2,1,2))")
                cql.execute(f"INSERT INTO {table} (id) VALUES ((3,3,3))")
                cql.execute(f"INSERT INTO {table} (id) VALUES ((3,1,4))")
                with new_function(cql, test_keyspace, row_body) as row_f:
                    with new_function(cql, test_keyspace, final_body) as final_f:
                        aggr_body = f"(tuple<int,int,int>) SFUNC {row_f} STYPE frozen<list<set<{typ}>>> finalfunc {final_f} INITCOND []"
                        with new_aggregate(cql, test_keyspace, aggr_body) as aggr_f:
                            result = cql.execute(f"SELECT {aggr_f}(id) AS result FROM {table}").one()
                            assert result.result == [18/7,8/5,13/7]

def test_drop_keyspace_with_uda(scylla_only, cql):
    ks = unique_name()
    cql.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': '1'}}")
    f1 = unique_name()
    cql.execute(f"CREATE FUNCTION {ks}.{f1}(acc int, val int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE lua AS $$ return acc $$")
    f2 = unique_name()
    cql.execute(f"CREATE FUNCTION {ks}.{f2}(acc int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE lua AS $$ return acc $$")
    agg = unique_name()
    cql.execute(f"CREATE AGGREGATE {ks}.{agg}(int) SFUNC {f1} STYPE int FINALFUNC {f2} INITCOND 0")
    aggregates_before = cql.execute(f"SELECT COUNT(*) AS result FROM system_schema.aggregates").one()
    cql.execute(f"DROP KEYSPACE {ks}")
    aggregates_after = cql.execute(f"SELECT COUNT(*) AS result FROM system_schema.aggregates").one()
    assert aggregates_before.result - aggregates_after.result == 1
    with pytest.raises(ConfigurationException, match="Cannot drop non existing keyspace"):
        cql.execute(f"DROP KEYSPACE {ks}")

# Test that replacing the state function, reduce function or the final function successfully changes the function used by the aggregate.
# When the state or final function is replaced, the new function should be used in following calls to the aggregate. Cassandra keeps using
# the old function, which we consider a cassandra bug (CASSANDRA-21786).
def test_replace_sfunc_ffunc(cql, test_keyspace, cassandra_bug):
    schema = "id bigint primary key"
    with new_test_table(cql, test_keyspace, schema) as table:
        cql.execute(f"INSERT INTO {table} (id) VALUES (1)")
        cql.execute(f"INSERT INTO {table} (id) VALUES (2)")
        cql.execute(f"INSERT INTO {table} (id) VALUES (3)")
        sum_partial_body = "(state bigint, val bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state + val'"
        sum_partial_body2 = "(state bigint, val bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state + 2 * val'"
        sum_final_body = "(state bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return state'"
        sum_final_body2 = "(state bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return 3 * state'"
        try:
            # Check if we can use lua, i.e. we're in Scylla
            with new_function(cql, test_keyspace, sum_partial_body):
                pass
        except:
            # We're in Cassandra, use java instead
            sum_partial_body = "(state bigint, val bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return state + val;'"
            sum_partial_body2 = "(state bigint, val bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return state + 2 * val;'"
            sum_final_body = "(state bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return state;'"
            sum_final_body2 = "(state bigint) CALLED ON NULL INPUT RETURNS bigint LANGUAGE java AS 'return 3 * state;'"

        with new_function(cql, test_keyspace, sum_partial_body) as sum_partial, new_function(cql, test_keyspace, sum_final_body) as sum_final:
            custom_sum_body = f"(bigint) SFUNC {sum_partial} STYPE bigint FINALFUNC {sum_final} INITCOND 0"
            with new_aggregate(cql, test_keyspace, custom_sum_body) as custom_sum:
                result = cql.execute(f"SELECT {custom_sum}(id) AS result FROM {table}").one()
                assert result.result == 6
                cql.execute(f"CREATE OR REPLACE FUNCTION {test_keyspace}.{sum_partial} {sum_partial_body2}")
                result = cql.execute(f"SELECT {custom_sum}(id) AS result FROM {table}").one()
                assert result.result == 12
                cql.execute(f"CREATE OR REPLACE FUNCTION {test_keyspace}.{sum_final} {sum_final_body2}")
                result = cql.execute(f"SELECT {custom_sum}(id) AS result FROM {table}").one()
                assert result.result == 36

# Test that CREATE OR REPLACE AGGREGATE which doesn't specify FINALFUNC or
# INITCOND (or specifies INITCOND null) removes the replaced aggregate's
# final function or initial condition - both from the schema tables and
# from the aggregate's behavior.
# Reproduces SCYLLADB-5162.
def test_replace_aggregate_removes_finalfunc_initcond(cql, test_keyspace):
    # Scylla supports Lua functions, Cassandra supports Java functions
    if is_scylla(cql):
        state_body = "(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'if s == nil then s = 0 end return s + a'"
        final_body = "(s int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return s * 100'"
    else:
        state_body = "(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return (s == null ? 0 : s) + a;'"
        final_body = "(s int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s * 100;'"
    with new_test_table(cql, test_keyspace, "p int primary key, v int") as table:
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 3)")
        with new_function(cql, test_keyspace, state_body) as state, new_function(cql, test_keyspace, final_body) as final:
            with new_aggregate(cql, test_keyspace, f"(int) SFUNC {state} STYPE int FINALFUNC {final} INITCOND 5") as aggr:
                def check(expected_result, expected_final, expected_initcond):
                    assert cql.execute(f"SELECT {test_keyspace}.{aggr}(v) FROM {table}").one()[0] == expected_result
                    assert list(cql.execute(f"SELECT final_func, initcond FROM system_schema.aggregates WHERE keyspace_name = '{test_keyspace}' AND aggregate_name = '{aggr}'")) == [(expected_final, expected_initcond)]
                replace = f"CREATE OR REPLACE AGGREGATE {test_keyspace}.{aggr}(int) SFUNC {state} STYPE int"
                check(800, final, '5')
                cql.execute(replace)
                check(3, None, None)
                cql.execute(replace + " INITCOND 7")
                check(10, None, '7')
                cql.execute(replace + " INITCOND null")
                check(3, None, None)
                cql.execute(replace + f" FINALFUNC {final}")
                check(300, final, None)
                cql.execute(replace)
                check(3, None, None)

# Test that CREATE OR REPLACE AGGREGATE of an existing aggregate changes
# its definition - its state function, final function and initial
# condition - as seen in the aggregate's results, in the schema table, and
# in DESCRIBE AGGREGATE.
# Reproduces SCYLLADB-5162 (the replaced aggregate kept being used until
# the node restarted).
def test_replace_aggregate_changes_definition(cql, test_keyspace):
    lua = {
        'st': "(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'if s == nil then s = 0 end return s + a'",
        'st2': "(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'if s == nil then s = 0 end return s + 10 * a'",
        'fin': "(s int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return s * 100'",
        'fin2': "(s int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return s * 1000'",
    }
    java = {
        'st': "(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return (s == null ? 0 : s) + a;'",
        'st2': "(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return (s == null ? 0 : s) + 10 * a;'",
        'fin': "(s int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s * 100;'",
        'fin2': "(s int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s * 1000;'",
    }
    # Scylla supports Lua functions, Cassandra supports Java functions
    bodies = lua if is_scylla(cql) else java
    with new_test_table(cql, test_keyspace, "p int primary key, v int") as table:
        cql.execute(f"INSERT INTO {table} (p, v) VALUES (1, 3)")
        with new_function(cql, test_keyspace, bodies['st']) as st, new_function(cql, test_keyspace, bodies['st2']) as st2, \
             new_function(cql, test_keyspace, bodies['fin']) as fin, new_function(cql, test_keyspace, bodies['fin2']) as fin2:
            with new_aggregate(cql, test_keyspace, f"(int) SFUNC {st} STYPE int INITCOND 5") as aggr:
                def replace_and_check(definition, expected_result, expected_state, expected_final, expected_initcond):
                    if definition:
                        cql.execute(f"CREATE OR REPLACE AGGREGATE {test_keyspace}.{aggr}(int) {definition}")
                    assert cql.execute(f"SELECT {test_keyspace}.{aggr}(v) FROM {table}").one()[0] == expected_result
                    assert list(cql.execute(f"SELECT state_func, final_func, initcond FROM system_schema.aggregates WHERE keyspace_name = '{test_keyspace}' AND aggregate_name = '{aggr}'")) == [(expected_state, expected_final, expected_initcond)]
                    desc = cql.execute(f"DESCRIBE AGGREGATE {test_keyspace}.{aggr}").one().create_statement
                    assert re.search(rf"SFUNC\s+(\w+\.)?{expected_state}\b", desc)
                    assert bool(re.search(rf"FINALFUNC\s+(\w+\.)?{expected_final}\b", desc)) if expected_final else ('FINALFUNC' not in desc)
                    assert bool(re.search(rf"INITCOND\s+{expected_initcond}\b", desc)) if expected_initcond else ('INITCOND' not in desc)
                replace_and_check(None, 8, st, None, '5')
                # Change the initial condition
                replace_and_check(f"SFUNC {st} STYPE int INITCOND 7", 10, st, None, '7')
                # Change the state function
                replace_and_check(f"SFUNC {st2} STYPE int INITCOND 7", 37, st2, None, '7')
                # Add a final function, then change it
                replace_and_check(f"SFUNC {st2} STYPE int FINALFUNC {fin} INITCOND 7", 3700, st2, fin, '7')
                replace_and_check(f"SFUNC {st2} STYPE int FINALFUNC {fin2} INITCOND 7", 37000, st2, fin2, '7')
                # Go back to the original definition
                replace_and_check(f"SFUNC {st} STYPE int INITCOND 5", 8, st, None, '5')

# Test that CREATE OR REPLACE AGGREGATE with a different REDUCEFUNC replaces
# the aggregate's reduce function (a Scylla extension), both in the schema
# table system_schema.scylla_aggregates and in the aggregate itself (as shown
# by DESCRIBE AGGREGATE).
# Reproduces SCYLLADB-5162 (the replaced aggregate kept its old reduce
# function until the node restarted).
def test_replace_aggregate_changes_reducefunc(scylla_only, cql, test_keyspace):
    row_body = "(acc bigint, val int) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return acc+val'"
    reduce_body = "(acc1 bigint, acc2 bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return acc1+acc2'"
    with new_function(cql, test_keyspace, row_body) as row_f, new_function(cql, test_keyspace, reduce_body) as reduce_f1, \
         new_function(cql, test_keyspace, reduce_body) as reduce_f2:
        with new_aggregate(cql, test_keyspace, f"(int) SFUNC {row_f} STYPE bigint REDUCEFUNC {reduce_f1} INITCOND 0") as aggr_f:
            cql.execute(f"CREATE OR REPLACE AGGREGATE {test_keyspace}.{aggr_f}(int) SFUNC {row_f} STYPE bigint REDUCEFUNC {reduce_f2} INITCOND 0")
            rows = list(cql.execute(f"SELECT reduce_func FROM system_schema.scylla_aggregates WHERE keyspace_name = '{test_keyspace}' AND aggregate_name = '{aggr_f}'"))
            assert [r.reduce_func for r in rows] == [reduce_f2]
            desc = cql.execute(f"DESCRIBE AGGREGATE {test_keyspace}.{aggr_f}").one().create_statement
            assert re.search(rf"REDUCEFUNC\s+(\w+\.)?{reduce_f2}\b", desc)

# Test that CREATE OR REPLACE AGGREGATE without REDUCEFUNC removes the
# replaced aggregate's reduce function (a Scylla extension), both from the
# schema table system_schema.scylla_aggregates and from the aggregate
# itself (as shown by DESCRIBE AGGREGATE). This is the same bug as
# SCYLLADB-5162, but for REDUCEFUNC.
def test_replace_aggregate_removes_reducefunc(scylla_only, cql, test_keyspace):
    row_body = "(acc bigint, val int) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return acc+val'"
    reduce_body = "(acc1 bigint, acc2 bigint) RETURNS NULL ON NULL INPUT RETURNS bigint LANGUAGE lua AS 'return acc1+acc2'"
    with new_function(cql, test_keyspace, row_body) as row_f, new_function(cql, test_keyspace, reduce_body) as reduce_f:
        with new_aggregate(cql, test_keyspace, f"(int) SFUNC {row_f} STYPE bigint REDUCEFUNC {reduce_f} INITCOND 0") as aggr_f:
            def check(expected_reduce_f):
                rows = list(cql.execute(f"SELECT reduce_func FROM system_schema.scylla_aggregates WHERE keyspace_name = '{test_keyspace}' AND aggregate_name = '{aggr_f}'"))
                assert [r.reduce_func for r in rows] == ([expected_reduce_f] if expected_reduce_f else [])
                desc = cql.execute(f"DESCRIBE AGGREGATE {test_keyspace}.{aggr_f}").one().create_statement
                assert ('REDUCEFUNC' in desc) == bool(expected_reduce_f)
            replace = f"CREATE OR REPLACE AGGREGATE {test_keyspace}.{aggr_f}(int) SFUNC {row_f} STYPE bigint"
            check(reduce_f)
            cql.execute(replace + " INITCOND 0")
            check(None)
            cql.execute(replace + f" REDUCEFUNC {reduce_f} INITCOND 0")
            check(reduce_f)

# Test that an aggregate cannot reference a UDT from another keyspace.
# Ported from scylla-dtest user_functions_test.py::test_aggregate_with_udt_keyspace_isolation (SCYLLADB-1928).
# Reproduces CASSANDRA-9409.
def test_aggregate_with_udt_keyspace_isolation(cql, test_keyspace):
    with new_type(cql, test_keyspace, "(a int)") as udt:
        _, udt_name = udt.split('.')
        with new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}") as other_ks:
            # The SFUNC 'plus' doesn't need to exist — the cross-keyspace
            # UDT reference error fires during type validation, before
            # function lookup.
            with pytest.raises(InvalidRequest, match="cannot refer to a user type in keyspace"):
                cql.execute(
                    f"CREATE AGGREGATE {other_ks}.suma ({test_keyspace}.{udt_name}) "
                    f"SFUNC plus STYPE int INITCOND 10")

# Test an aggregate whose state type is a UDT with a case-sensitive field
# name, with an initial condition. The initial condition is saved in the
# schema as a CQL literal, which must quote this field name so it can be read
# back. Cassandra has a similar bug, CASSANDRA-21747: CREATE AGGREGATE fails
# with "Unknown field 'a'", so this test is marked cassandra_bug.
# Reproduces SCYLLADB-5270 (the field name wasn't quoted, so reading the saved
# literal back failed, which stopped group 0).
def test_uda_initcond_udt_case_sensitive_field(cql, test_keyspace, cassandra_bug):
    # A state function adding x to the UDT's only field.
    # Scylla supports Lua functions, Cassandra supports Java functions
    if is_scylla(cql):
        body = "LANGUAGE lua AS 'for k, v in pairs(s) do s[k] = v + x end return s'"
    else:
        body = "LANGUAGE java AS 's.setInt(0, s.getInt(0) + x); return s;'"
    with new_type(cql, test_keyspace, '("A" int)') as udt:
        with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, x int') as table:
            cql.execute(f'INSERT INTO {table} (p, x) VALUES (1, 2)')
            cql.execute(f'INSERT INTO {table} (p, x) VALUES (2, 3)')
            with new_function(cql, test_keyspace, f'(s {udt}, x int) RETURNS NULL ON NULL INPUT RETURNS {udt} {body}') as sf:
                with new_aggregate(cql, test_keyspace, f'(int) SFUNC {sf} STYPE {udt} INITCOND {{"A": 10}}') as agg:
                    select = f'SELECT {test_keyspace}.{agg}(x) FROM {table}'
                    assert [tuple(r[0]) for r in cql.execute(select)] == [(15,)]
                    # DESCRIBE AGGREGATE prints the initial condition in the
                    # same way, and its output must re-create the aggregate.
                    desc = cql.execute(f'DESCRIBE AGGREGATE {test_keyspace}.{agg}').one().create_statement
                    cql.execute(f'DROP AGGREGATE {test_keyspace}.{agg}')
                    cql.execute(desc)
                    assert [tuple(r[0]) for r in cql.execute(select)] == [(15,)]

# Test that CREATE AGGREGATE refuses a state function declared RETURNS NULL
# ON NULL INPUT when there is no INITCOND (or INITCOND is null): The state
# starts as null, so such a state function would never be called, and the
# aggregate would always return null. With an INITCOND, or with a state
# function declared CALLED ON NULL INPUT, the aggregate can be created.
# Reproduces SCYLLADB-5158.
def test_create_aggregate_null_state_with_returns_null_sfunc(cql, test_keyspace):
    def sfunc(on_null):
        if is_scylla(cql):
            return f"(s int, a int) {on_null} ON NULL INPUT RETURNS int LANGUAGE lua AS 'return a'"
        return f"(s int, a int) {on_null} ON NULL INPUT RETURNS int LANGUAGE java AS 'return a;'"
    with new_function(cql, test_keyspace, sfunc('RETURNS NULL')) as sf:
        agg = f'{test_keyspace}.{unique_name()}'
        try:
            for initcond in ['', ' INITCOND null']:
                with pytest.raises(InvalidRequest, match=f'without INITCOND because state function {test_keyspace}.{sf} does not accept'):
                    cql.execute(f'CREATE AGGREGATE {agg}(int) SFUNC {sf} STYPE int{initcond}')
        finally:
            # If CREATE AGGREGATE wrongly succeeded, drop the aggregate so
            # the function can be dropped.
            cql.execute(f'DROP AGGREGATE IF EXISTS {agg}')
        with new_aggregate(cql, test_keyspace, f'(int) SFUNC {sf} STYPE int INITCOND 0'):
            pass
    with new_function(cql, test_keyspace, sfunc('CALLED')) as sf:
        with new_aggregate(cql, test_keyspace, f'(int) SFUNC {sf} STYPE int'):
            pass

# Test a user-defined aggregate with a state function, a final function
# and an initial condition, and that an aggregate can't be created with
# a state function or final function which isn't an existing function.
# Translated from scylla-dtest's user_functions_test.py::TestUserFunctions::test_aggregate_udf.
def test_aggregate_with_final_func_and_initcond(scylla_only, cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'key int PRIMARY KEY, val int') as table:
        for x in range(1, 4):
            cql.execute(f'INSERT INTO {table} (key, val) VALUES ({x}, {x})')
        with new_function(cql, test_keyspace, "(key int, val int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return key + val'") as plus, \
             new_function(cql, test_keyspace, "(key int) CALLED ON NULL INPUT RETURNS text LANGUAGE lua AS 'return tostring(key)'") as stri, \
             new_function(cql, test_keyspace, "(a int, b double) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return a + b'") as test:
            with new_aggregate(cql, test_keyspace, f'(int) SFUNC {plus} STYPE int FINALFUNC {stri} INITCOND 10') as suma:
                # 10 + 1 + 2 + 3
                assert list(cql.execute(f'SELECT {test_keyspace}.{suma}(val) FROM {table}')) == [('16',)]
            with new_aggregate(cql, test_keyspace, f'(double) SFUNC {test} STYPE int') as aggy:
                # An aggregate can't be the state function of another aggregate
                with pytest.raises(InvalidRequest, match='State function .* not found'):
                    cql.execute(f'CREATE AGGREGATE {test_keyspace}.{unique_name()}(int) SFUNC {aggy} STYPE int')
                # A function which doesn't exist can't be the final function
                with pytest.raises(InvalidRequest, match='Final function .* not found'):
                    cql.execute(f'CREATE AGGREGATE {test_keyspace}.{unique_name()}(int) SFUNC {plus} STYPE int FINALFUNC {unique_name()}')

# Test that after ALTER TYPE adds a field to a UDT used by an aggregate (here,
# as its argument and state type), the aggregate can still be used, and sees
# the new field. Also check that the aggregate can then be dropped and
# re-created.
# Reproduces #12787 (the aggregate and its state function kept the old
# version of the UDT, so the aggregate couldn't be used, and DROP AGGREGATE
# left it behind in memory).
def test_uda_after_alter_type(cql, test_keyspace):
    # Scylla supports Lua functions, Cassandra supports Java functions
    body = "LANGUAGE lua AS 'return x'" if is_scylla(cql) else "LANGUAGE java AS 'return x;'"
    with new_type(cql, test_keyspace, '(a int)') as udt:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, u frozen<{udt}>') as table:
            # The state function returns the last value it was given.
            with new_function(cql, test_keyspace, f'(s {udt}, x {udt}) CALLED ON NULL INPUT RETURNS {udt} {body}') as last:
                agg = f'{test_keyspace}.{unique_name()}'
                create = f'CREATE AGGREGATE {agg}({udt}) SFUNC {last} STYPE {udt}'
                cql.execute(create)
                try:
                    cql.execute(f'INSERT INTO {table} (p, u) VALUES (1, {{a: 1}})')
                    assert [tuple(r[0]) for r in cql.execute(f'SELECT {agg}(u) FROM {table}')] == [(1,)]
                    cql.execute(f'ALTER TYPE {udt} ADD b text')
                    cql.execute(f"INSERT INTO {table} (p, u) VALUES (1, {{a: 2, b: 'x'}})")
                    assert [tuple(r[0]) for r in cql.execute(f'SELECT {agg}(u) FROM {table}')] == [(2, 'x')]
                    cql.execute(f'DROP AGGREGATE {agg}')
                    with pytest.raises(InvalidRequest, match='nknown function'):
                        cql.execute(f'SELECT {agg}(u) FROM {table}')
                    cql.execute(create)
                    assert [tuple(r[0]) for r in cql.execute(f'SELECT {agg}(u) FROM {table}')] == [(2, 'x')]
                finally:
                    cql.execute(f'DROP AGGREGATE IF EXISTS {agg}')

# An aggregate's initial condition is saved in the schema as a CQL literal,
# which names the fields of a UDT in the aggregate's state type. So a field
# of this UDT can't be renamed or have its type changed (Cassandra doesn't
# allow changing a field's type at all), but fields can be added - and the
# aggregate then uses the new version of the type, including for its initial
# condition.
# Reproduces #12787 (renaming the field, which was allowed, made it
# impossible to read the aggregate's schema back).
def test_uda_initcond_alter_type(cql, test_keyspace):
    # Scylla supports Lua functions, Cassandra supports Java functions
    body = "LANGUAGE lua AS 'return x'" if is_scylla(cql) else "LANGUAGE java AS 'return x;'"
    with new_type(cql, test_keyspace, '(a int)') as udt:
        with new_test_table(cql, test_keyspace, f'p int PRIMARY KEY, u frozen<{udt}>') as table:
            # The state function returns the last value it was given.
            with new_function(cql, test_keyspace, f'(s {udt}, x {udt}) CALLED ON NULL INPUT RETURNS {udt} {body}') as last:
                with new_aggregate(cql, test_keyspace, f'({udt}) SFUNC {last} STYPE {udt} INITCOND {{a: 7}}') as agg:
                    with pytest.raises(InvalidRequest, match='still used in INITCOND'):
                        cql.execute(f'ALTER TYPE {udt} RENAME a TO c')
                    with pytest.raises(InvalidRequest, match='still used in INITCOND|no longer supported'):
                        cql.execute(f'ALTER TYPE {udt} ALTER a TYPE blob')
                    cql.execute(f'ALTER TYPE {udt} ADD b text')
                    # On an empty table, the result is the initial condition.
                    [result] = [r[0] for r in cql.execute(f'SELECT {test_keyspace}.{agg}(u) FROM {table}')]
                    assert result._fields == ('a', 'b')
                    assert tuple(result) == (7, None)
                    cql.execute(f"INSERT INTO {table} (p, u) VALUES (1, {{a: 2, b: 'x'}})")
                    assert [tuple(r[0]) for r in cql.execute(f'SELECT {test_keyspace}.{agg}(u) FROM {table}')] == [(2, 'x')]
            # Without an aggregate using the type in its initial condition,
            # its field can be renamed.
            cql.execute(f'ALTER TYPE {udt} RENAME a TO c')

# Returns the definition of a function (s int, a int) returning s + n * a,
# in Lua for Scylla and in Java for Cassandra.
def sum_function(cql, n):
    if is_scylla(cql):
        return f"(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE lua AS 'return s + {n} * a'"
    return f"(s int, a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s + {n} * a;'"

# Test that a prepared statement calling an aggregate uses the new version of
# the aggregate after CREATE OR REPLACE AGGREGATE replaced it.
# Reproduces SCYLLADB-5272 (the prepared statement kept using the old version).
def test_uda_prepared_after_replace(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int') as table:
        cql.execute(f'INSERT INTO {table} (p, v) VALUES (1, 3)')
        with new_function(cql, test_keyspace, sum_function(cql, 1)) as sf:
            with new_aggregate(cql, test_keyspace, f'(int) SFUNC {sf} STYPE int INITCOND 0') as agg:
                stmt = cql.prepare(f'SELECT {test_keyspace}.{agg}(v) FROM {table}')
                assert list(cql.execute(stmt)) == [(3,)]
                cql.execute(f'CREATE OR REPLACE AGGREGATE {test_keyspace}.{agg}(int) SFUNC {sf} STYPE int INITCOND 10')
                assert list(cql.execute(stmt)) == [(13,)]

# Test that a prepared statement calling an aggregate fails after the
# aggregate was dropped.
# Reproduces SCYLLADB-5272 (the prepared statement kept using the dropped
# aggregate).
def test_uda_prepared_after_drop(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int') as table:
        cql.execute(f'INSERT INTO {table} (p, v) VALUES (1, 3)')
        with new_function(cql, test_keyspace, sum_function(cql, 1)) as sf:
            agg = f'{test_keyspace}.{unique_name()}'
            cql.execute(f'CREATE AGGREGATE {agg}(int) SFUNC {sf} STYPE int INITCOND 0')
            try:
                stmt = cql.prepare(f'SELECT {agg}(v) FROM {table}')
                assert list(cql.execute(stmt)) == [(3,)]
                cql.execute(f'DROP AGGREGATE {agg}')
                with pytest.raises(InvalidRequest, match='nknown function'):
                    cql.execute(stmt)
            finally:
                cql.execute(f'DROP AGGREGATE IF EXISTS {agg}')

# Test that a prepared statement calling an aggregate uses the new version of
# the aggregate's state function after CREATE OR REPLACE FUNCTION replaced
# it. Cassandra keeps using the old state function even in an unprepared
# statement (CASSANDRA-21786), so this test fails there.
# Reproduces SCYLLADB-5272 (the prepared statement kept using the old version
# of the aggregate, with the old state function).
def test_uda_prepared_after_replace_sfunc(cql, test_keyspace, cassandra_bug):
    with new_test_table(cql, test_keyspace, 'p int PRIMARY KEY, v int') as table:
        cql.execute(f'INSERT INTO {table} (p, v) VALUES (1, 3)')
        with new_function(cql, test_keyspace, sum_function(cql, 1)) as sf:
            with new_aggregate(cql, test_keyspace, f'(int) SFUNC {sf} STYPE int INITCOND 0') as agg:
                stmt = cql.prepare(f'SELECT {test_keyspace}.{agg}(v) FROM {table}')
                assert list(cql.execute(stmt)) == [(3,)]
                cql.execute(f'CREATE OR REPLACE FUNCTION {test_keyspace}.{sf} {sum_function(cql, 2)}')
                assert list(cql.execute(stmt)) == [(6,)]
