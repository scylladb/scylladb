=========================
Run ScyllaDB in Docker
=========================


Each ScyllaDB version is available as a Docker image you can use to create
a ScyllaDB container.

Running ScyllaDB in Docker is the simplest way to experiment with ScyllaDB in
non-production environments. In production environments, additional tuning is
required to run a stateful container and maximize performance; follow
:doc:`Best Practices for Running ScyllaDB on Docker </operating-scylla/procedures/tips/best-practices-scylla-on-docker>`.

Prerequisites
---------------

#. Download and install Docker from the `Docker website <https://docs.docker.com/get-docker/>`_.
#. Download the ScyllaDB image from `DockerHub <https://hub.docker.com/r/scylladb/scylla>`_
   (the latest stable ScyllaDB version will be downloaded):
   
   .. code::
    
    docker pull scylladb/scylla

Examples
-----------

To start a one-node ScyllaDB instance:

.. code::
    
    docker run --name scylla -p 9042:9042 -d scylladb/scylla

The ``-p 9042:9042`` option publishes the CQL port on the host, so that
drivers and applications on the host can connect to ScyllaDB at
``127.0.0.1:9042``. You need this option on macOS and Windows, where the host
cannot reach the container IP address directly.
Host access through the published port works only for this one-node setup.
On macOS and Windows, drivers on the host cannot reach the other nodes of the
multi-node cluster below, because those nodes are available only at their
container IP addresses.

To add more nodes:

.. code::
    
    docker run --name scylla-node2 -d scylladb/scylla --seeds="$(docker inspect --format='{{ .NetworkSettings.IPAddress }}' scylla)"

.. code::
    
    docker run --name scylla-node3 -d scylladb/scylla --seeds="$(docker inspect --format='{{ .NetworkSettings.IPAddress }}' scylla)"

To verify that the cluster is up and running:

.. code::
    
    docker exec -it scylla nodetool status

To start cqlsh to interact with ScyllaDB:

.. code::
    
    docker exec -it scylla cqlsh


Useful Resources
-------------------

* `Documentation for the ScyllaDB Docker image <https://hub.docker.com/r/scylladb/scylla>`_ on DockerHub.
* :doc:`Best Practices for Running ScyllaDB on Docker </operating-scylla/procedures/tips/best-practices-scylla-on-docker>`
  in the ScyllaDB documentation.
* `Quick Wins Lab <https://university.scylladb.com/courses/scylla-essentials-overview/lessons/quick-wins-install-and-run-scylla/topic/quick-wins-lab/>`_
  using Docker on ScyllaDB University.
* `ScyllaDB on Docker <https://www.scylladb.com/2016/11/09/scylla-on-docker/>`_ blog post.






