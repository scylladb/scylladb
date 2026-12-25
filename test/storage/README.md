Two of the storage tests require externally mounted volumes to be used by
scylla cluster nodes: test_boot_time_resharding.py here and
test/cluster/storage/test_out_of_space_prevention.py. The volumes are passed with
--workdir.

The volumes can be of any size. A help generator `space_limited_servers` is provided
to easily create a cluster of any given number of nodes, where each node operates in
a separate volume.
