-- The cluster config a new cluster is created with, named by initial_cluster_config_file
-- in scylla.yaml. Only the node that creates the cluster uses it: a node that joins an
-- existing cluster, or restarts, ignores it. Change the config of an existing cluster
-- with CQL instead.

-- New clusters use the rate-matching compaction controller. Clusters created before
-- keep the backlog-proportional one, the default, until changed with CQL.
ALTER CLUSTER WITH compaction_controller = 'rate_matching';
