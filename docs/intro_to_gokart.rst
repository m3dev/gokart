Intro To Gokart
===============


Installation
------------

Within the activated Python environment, use the following command to install gokart.

.. code:: sh

    pip install gokart

If you use pandas, the Redis lock, or S3 or GCS as a data store, install the corresponding extras:

.. code:: sh

    pip install gokart[pandas]  # pandas support
    pip install gokart[s3]   # S3 support
    pip install gokart[gcs]  # GCS support
    pip install gokart[redis]  # Redis lock support
    pip install gokart[all]  # pandas, S3, GCS and Redis

``pip install gokart`` does not install pandas or pyarrow. Install ``gokart[pandas]`` to use the :doc:`features for pandas <for_pandas>`, including CSV, TSV, JSON, NDJSON, Parquet and Feather files of tasks that are not typed with a polars DataFrame or LazyFrame.


Quickstart
----------

A minimal gokart tasks looks something like this:


.. code:: python

    import gokart

    class Example(gokart.TaskOnKart[str]):
        def run(self):
            self.dump('Hello, world!')

    task = Example()
    output = gokart.build(task)
    print(output)


``gokart.build`` return the result of dump by ``gokart.TaskOnKart``. The example will output the following.


.. code:: sh

    Hello, world!


``gokart`` records all the information needed for Machine Learning. By default, ``resources`` will be generated in the same directory as the script.

.. code:: sh

    $ tree resources/
    resources/
    ├── __main__
    │   └── Example_8441c59b5ce0113396d53509f19371fb.pkl
    └── log
        ├── module_versions
        │   └── Example_8441c59b5ce0113396d53509f19371fb.txt
        ├── processing_time
        │   └── Example_8441c59b5ce0113396d53509f19371fb.pkl
        ├── random_seed
        │   └── Example_8441c59b5ce0113396d53509f19371fb.pkl
        ├── task_log
        │   └── Example_8441c59b5ce0113396d53509f19371fb.pkl
        └── task_params
            └── Example_8441c59b5ce0113396d53509f19371fb.pkl


The result of dumping the task will be saved in the ``__name__`` directory.


.. code:: python

    import pickle

    with open('resources/__main__/Example_8441c59b5ce0113396d53509f19371fb.pkl', 'rb') as f:
        print(pickle.load(f))  # Hello, world!


That will be given hash value depending on the parameter of the task. This means that if you change the parameter of the task, the hash value will change, and change output file. This is very useful when changing parameters and experimenting. Please refer to :doc:`task_parameters` section for task parameters. Also see :doc:`task_on_kart` section for information on how to return this output destination.


In addition, the following files are automatically saved as ``log``.

- ``module_versions``: The versions of all modules that were imported when the script was executed. For reproducibility.
- ``processing_time``: The execution time of the task.
- ``random_seed``: This is random seed of python and numpy. For reproducibility in Machine Learning. Please refer to :doc:`task_settings` section.
- ``task_log``: This is the output of the task logger.
- ``task_params``: This is task's parameters. Please refer to :doc:`task_parameters` section.


How to running task
-------------------

Gokart has ``run`` and ``build`` methods for running task. Each has a different purpose.

- ``gokart.run``: uses arguments on the shell. On normal completion, ``gokart.run()`` passes the status code to ``sys.exit()``, so it does not return it.
- ``gokart.build``: uses inline code on jupyter notebook, IPython, and more. return task output.


.. note::

    It is not recommended to use ``gokart.run`` and ``gokart.build`` together in the same script. Because ``gokart.build`` will clear the contents of ``luigi.register``. It's the only way to handle duplicate tasks.


gokart.run
~~~~~~~~~~

The :func:`~gokart.run` is running on shell.

.. code:: python

    import gokart
    import luigi

    class SampleTask(gokart.TaskOnKart[str]):
        param = luigi.Parameter()

        def run(self):
            self.dump(self.param)

    gokart.run()


.. code:: sh

    python sample.py SampleTask --local-scheduler --param=hello


If you were to write it in Python, it would be the same as the following behavior.


.. code:: python

    gokart.run(['SampleTask', '--local-scheduler', '--param=hello'])


gokart.build
~~~~~~~~~~~~

The :func:`~gokart.build` is inline code.

.. code:: python

    import gokart
    import luigi

    class SampleTask(gokart.TaskOnKart[str]):
        param: luigi.Parameter = luigi.Parameter()

        def run(self):
            self.dump(self.param)

    gokart.build(SampleTask(param='hello'), return_value=False)


To output logs of each tasks, you can pass `~log_level` parameter to `~gokart.build` as follows:

.. code:: python

    gokart.build(SampleTask(param='hello'), return_value=False, log_level=logging.DEBUG)


This feature is very useful for running `~gokart` on jupyter notebook.
When some tasks are failed, an external dependency is missing, or a task was not run, gokart.build raises GokartBuildError. Its `status` attribute is the `luigi.LuigiStatusCode` of the build, which tells apart a missing external dependency (`MISSING_EXT`) or a task that was not run (`NOT_RUN`) from a failed task. gokart.build also raises GokartBuildError when the requested task did not complete although luigi reports `SUCCESS_WITH_RETRY` (every failed task succeeded on a retry, but e.g. an external dependency of the requested task is still missing); `status` is `SUCCESS_WITH_RETRY` then. `raised_exceptions` only holds the exceptions of failed task runs, so use `status` as the authoritative signal. With `workers > 1` (or a worker `timeout`, or `force_multiprocessing`), tasks run in worker processes, and each exception in `raised_exceptions` is a copy sent back by pickle: its `__traceback__` is lost, so the traceback in the worker process is added as a note (`__notes__`). An exception that can't be pickled and unpickled becomes `gokart.errors.ChildProcessTaskError`, which keeps the original type name, message and traceback as strings. If you have to get tracebacks, you should set `log_level` as `logging.DEBUG`.


Local scheduling
----------------

The default scheduler is ``"luigi"``. Select ``"native"`` to
let gokart manage task state, dispatch and build status in memory.

.. code:: python

    output = gokart.build(SampleTask(param='hello'), scheduler='native')

Pass ``workers > 1`` explicitly to run up to that many tasks in forked processes.
The parent schedules shared dependencies once by task ID. Outputs must be visible
across processes. Parallel native builds reject ``InMemoryTarget``.

Setting ``workers > 1`` in configuration alone raises ``ValueError``.

With any worker count, an incomplete yield restarts ``run()`` from the beginning.
If a task yields incomplete dependencies ``k`` times before succeeding, it starts
``k + 1`` times. Make the code before each yield safe to repeat.

With multiple workers, an incomplete yield sends the yielded task instances
back to the parent using pickle, including with the default ``reset_register=True``.
Use picklable tasks.
Each restart uses a fresh process. Changes to ``self`` and globals
are lost between attempts. Persist progress in shared targets and finish any
subprocesses before yielding. The worker stops the attempt's process group
when it receives an incomplete yield.

The worker tracks unfinished task IDs within one build. It checks yielded tasks,
Luigi wrappers, strict and modification-time dependencies, and inputs forwarded
through ``TaskOnKart.input()`` during output checks. It cannot infer undeclared
dependencies from arbitrary file reads or custom completion logic.
Inside a generator, the default ``TaskOnKart.complete()`` reports unfinished
writers as incomplete. Yield the dependency to release the worker slot instead
of polling for completion. If a regular ``run()`` returns a generator, checks
made before it returns on the first attempt run outside this protection.
Put the check inside the generator or yield the dependency directly.

When you yield ``luigi.DynamicRequirements`` with multiple native workers,
the worker checks dependencies for unfinished writers even if
``custom_complete`` returns ``True``. The build can fail if
``WrapperTask.requires()`` raises during this check. Keep dependency information
available, or use ``workers=1`` if the callback can verify cached outputs
without inspecting dependencies.

.. code:: python

    output = gokart.build(SampleTask(param='hello'), scheduler='native', workers=4)

Each task incurs the cost of a fork, so ``workers=1`` can be faster for short tasks.
If the parent is killed before it can clean up, workers and their descendants
may keep running in separate process groups.

Passing ``scheduler="incremental"`` to ``gokart.build`` emits a ``DeprecationWarning``.
This option is scheduled for removal in v3.0.0. For single-worker local builds
that meet the requirements below, replace ``scheduler="incremental"`` with
``scheduler="native"``. Otherwise, use ``scheduler="luigi"`` or omit the option.

Tasks still use Luigi parameters, targets and events. With one worker (the default),
the native worker registers yielded
task instances directly without looking up their classes in Luigi's registry or
reconstructing them from string parameters. This preserves instance state and
works with the default ``reset_register=True``. Parameters still need to serialize
for task IDs and registration.

Like ``"incremental"``, native scheduling propagates priority to dependencies,
raises ``ValueError`` for cycles and fails a task if its inputs disappear before execution.
A repeated incomplete yield at the same position with the same task IDs fails after
``max_reschedules`` extra attempts. Independent branches can still finish.
Failures raise ``GokartBuildError`` with a status and collected run exceptions.
Native errors omit the Luigi execution summary.

If ``requires()`` returns the same task ID twice, first with ``rerun=False``
and then with ``rerun=True``, the native build can fail even with one worker.
Request that dependency only once, with ``rerun=True``.

Within a native build, registering the same task ID again after a run failure
(``FAILED``) or scheduling failure (``UNKNOWN``) does not retry it. A parent blocked
by a failed child stays pending and emits no ``FAILURE`` event. If only the child
fails and it is a ``TaskOnKart``, ``raised_exceptions`` contains only its exception.

If ``disabled=True`` on the root or a dependency prevents the root from running
and there are no failures or missing external inputs, the build raises
``GokartBuildError`` with status ``NOT_RUN`` and an empty ``raised_exceptions``.

Native builds accept a positive ``workers`` count, ``assistant=False``, ``parallel_scheduling=False``
and ``parallel_scheduling_processes=0`` as environment options. Other environment
options raise ``ValueError``. Remote scheduling, parallel dependency discovery, batching, resources,
task retries, scheduler messages, timeouts, keep-alive, external retries, task limits,
process contexts and completion caching are unsupported. There is no scheduler UI
for progress updates and no worker shutdown signal handler.
