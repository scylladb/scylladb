-- The cluster config a new cluster is created with, named by initial_cluster_config_file
-- in scylla.yaml. Only the node that creates the cluster uses it: a node that joins an
-- existing cluster, or restarts, ignores it. Change the config of an existing cluster
-- with CQL instead.

-- New clusters use the rate-matching compaction controller. Clusters created before
-- keep the backlog-proportional one, the default, until changed with CQL.
ALTER CLUSTER WITH compaction_controller = 'rate_matching';

-- New clusters create keyspaces with tablets, unless CREATE KEYSPACE opts out with
-- tablets = {'enabled': false}. This takes precedence over tablets_mode_for_new_keyspaces
-- in scylla.yaml on every node. Set it to 'enforced' to reject keyspaces without tablets.
ALTER CLUSTER WITH tablets_mode_for_new_keyspaces = 'enabled';

-- New clusters require every keyspace that uses tablets to list the racks of its replicas
-- and to be RF-rack-valid: CREATE KEYSPACE turns a numeric replication factor into a rack
-- list, with one replica in a rack, so the replication factor of a datacenter cannot exceed
-- its number of racks. Keyspaces without tablets are not affected. These take precedence
-- over enforce_rack_list and rf_rack_valid_keyspaces in scylla.yaml on every node.
ALTER CLUSTER WITH enforce_rack_list = true;
ALTER CLUSTER WITH rf_rack_valid_keyspaces = true;
