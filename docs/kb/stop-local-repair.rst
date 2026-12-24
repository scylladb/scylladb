Stopping a local repair
=======================

Stopping the ``nodetool repair`` command, for example with Ctrl+C, does not stop
the repair that runs in ScyllaDB. To stop the repair, use the REST API.
The repair does not stop immediately after you send the request.


Issue description
-----------------

I have started a local repair using ``nodetool repair``

I have decided to stop the repair by issuing 

.. code-block:: sh

   curl -X POST --header 'Content-Type: application/json' --header 'Accept: application/json' 'http://localhost:10000/storage_service/force_terminate_repair'


Checking the repair status, I still see the repair running:

.. code-block:: sh

  curl -X GET --header 'Accept: application/json' 'http://localhost:10000/storage_service/active_repair/'
  [1]


Resolution
----------

**IMPORTANT:** Abort via the http rest api sets the abort flag and the abort does not happen immediately. The repair checks for the abort flag at the beginning of each step, e.g., negotiate_sync_boundary, get_missing_rows_from_follower_nodes, send_missing_rows_to_follower_nodes.

Each step might take a while, so if you abort and check again immediately, the repair in question might still be in RUNNING state.

If the repair is still running after a while, send the same
``force_terminate_repair`` request again. It is safe to send this request at any
time. You do not need to check the repair status before you send it again.

*Send the stop request again:*

.. code-block:: sh

   curl -X POST "http://127.0.0.2:10000/storage_service/force_terminate_repair"


**NOTE:** If you are using `ScyllaDB Manager <https://manager.docs.scylladb.com/>`_ for repairs, a simple stop command via sctool already implements all the needed logic to gracefully stop a repair.
