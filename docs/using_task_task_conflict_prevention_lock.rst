Task conflict prevention lock
=============================

If there is a possibility of multiple worker nodes executing the same task, the same ``run()`` may be executed on several nodes at once.
The run lock introduced in this page prevents it: the gokart worker takes a lock for a task with ``should_lock_run=True`` before it runs the task,
and a task whose lock is held by another worker waits until the lock is released (see :doc:`efficient_run_on_multi_workers`).

Outputs are not locked when they are dumped, loaded or removed. Every output is written to a temporary file first and moved (or uploaded) to its path when the write completes,
so a task never reads an output that is only partly written.
The locks that gokart used to take on ``dump()``, ``load()`` and ``remove()`` of outputs were removed (`#713 <https://github.com/m3dev/gokart/issues/713>`_).
gokart 2.0.0 also removed the retry of the whole ``gokart.build`` on ``TaskLockException``: ``TaskLockException``, ``gokart.errors.HasLockedTaskException``
and the ``task_lock_exception_max_tries`` / ``task_lock_exception_max_wait_seconds`` arguments of ``gokart.build`` no longer exist (`#604 <https://github.com/m3dev/gokart/issues/604>`_).
Passing either argument now makes luigi raise ``UnknownParameterException``. The gokart worker waits for a locked task instead.

Requires
--------

You need to install the ``redis`` client with ``pip install gokart[redis]``, and set up a `redis <https://redis.io/topics/quickstart>`_ server, for using this advanced feature.
When a Redis lock backend is configured (``url`` of ``[gokart_lock]``), a task with ``should_lock_run=True`` raises ``ImportError`` at construction if the ``redis`` client is not installed.
The run lock can also be stored on GCS or S3 instead of Redis (see :doc:`efficient_run_on_multi_workers`).


How to use
-----------


1. Set up a redis server at somewhere accessible from gokart/luigi jobs.

    e.g. Following script will run redis at your localhost.
    
    .. code:: bash

        $ redis-server

2. Set the redis server URL in the ``[gokart_lock]`` section of your config file.

    e.g.

    .. code::

        [gokart_lock]
        url=redis://localhost:6379
        timeout=180

    The URL has the form ``redis://host[:port][/db]``. The port defaults to 6379 and the db number to 0. Use ``rediss://`` to connect over TLS.
    Do not put a password in the URL: gokart reads it from the environment variable ``GOKART_REDIS_PASSWORD`` (no password is sent when it is unset or empty).

    .. code::

        [gokart_lock]
        url=rediss://redis.example.com:6380/2

    .. code::

        $ export GOKART_REDIS_PASSWORD=...

    ``timeout`` is the number of seconds after which a lock is released without extension (180 by default). With Redis, a ``timeout`` of 10 seconds or less raises ``ValueError`` when a task with ``should_lock_run=True`` is created (tasks without it are not checked), because the lock would expire before the next heartbeat (every 10 seconds) extends it.

    The ``redis_host``, ``redis_port`` and ``redis_timeout`` parameters of gokart.TaskOnKart were removed in gokart 2.0.0 (`#685 <https://github.com/m3dev/gokart/issues/685>`_).
    Use ``url`` and ``timeout`` of ``[gokart_lock]`` instead; on the command line, ``--redis-host=localhost --redis-port=6379`` becomes ``--gokart-lock-url=redis://localhost:6379``.
    If a config file still sets them in the ``[TaskOnKart]`` section or the section of a task, creating a task with ``should_lock_run=True`` raises ``ValueError``; other tasks ignore them, so remove them if you do not use the run lock.

3. Set ``should_lock_run`` of the tasks that should not run on several nodes at once.

    .. code:: python

        class SampleTask(gokart.TaskOnKart):
            should_lock_run = True

    The run lock is taken by the gokart worker, i.e. when the task is run with ``gokart.build`` or ``gokart.run``.
    Setting only ``url`` does not lock anything.
    Creating a task with ``should_lock_run=True`` raises ``ValueError`` when ``url`` of ``[gokart_lock]`` is not set.
