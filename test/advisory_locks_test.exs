defmodule EventStore.AdvisoryLocksTest do
  use EventStore.StorageCase

  alias EventStore.{AdvisoryLocks, Config, Wait}
  alias EventStore.Storage

  @locks TestEventStore.EventStore.AdvisoryLocks
  @conn TestEventStore.EventStore.AdvisoryLocks.Postgrex

  setup do
    postgrex_config = Config.parsed(TestEventStore, :eventstore) |> Config.default_postgrex_opts()

    conn = start_supervised!({Postgrex, postgrex_config})

    [conn: conn]
  end

  describe "acquire lock" do
    test "should acquire lock when available" do
      assert {:ok, lock} = AdvisoryLocks.try_advisory_lock(@locks, 1)

      assert is_reference(lock)
    end

    test "should acquire lock when same process already has lock" do
      assert {:ok, lock1} = AdvisoryLocks.try_advisory_lock(@locks, 1)
      assert {:ok, lock2} = AdvisoryLocks.try_advisory_lock(@locks, 1)
      assert {:ok, lock3} = AdvisoryLocks.try_advisory_lock(@locks, 1)

      assert is_reference(lock1)
      assert is_reference(lock2)
      assert is_reference(lock3)
    end

    test "should fail to acquire lock when already taken", %{conn: conn, schema: schema} do
      :ok = Storage.Lock.try_acquire_exclusive_lock(conn, 1, schema: schema)

      assert {:error, :lock_already_taken} = AdvisoryLocks.try_advisory_lock(@locks, 1)
    end
  end

  describe "release lock" do
    test "should release lock when process terminates", %{conn: conn, schema: schema} do
      reply_to = self()

      pid =
        spawn_link(fn ->
          {:ok, _lock} = AdvisoryLocks.try_advisory_lock(@locks, 1)

          send(reply_to, :lock_acquired)

          # Wait until shutdown
          receive do
            :shutdown -> :ok
          end
        end)

      assert_receive :lock_acquired

      assert {:error, :lock_already_taken} =
               Storage.Lock.try_acquire_exclusive_lock(conn, 1, schema: schema)

      send(pid, :shutdown)

      # Wait for lock to be released after process terminates
      Wait.until(fn ->
        assert :ok = Storage.Lock.try_acquire_exclusive_lock(conn, 1, schema: schema)
      end)
    end
  end

  describe "disconnect" do
    test "should send `lock_released` message" do
      {:ok, lock} = AdvisoryLocks.try_advisory_lock(@locks, 1)

      EventStore.ProcessHelper.shutdown(lock_pool())

      assert_receive({AdvisoryLocks, :lock_released, ^lock, :shutdown})
    end

    test "should fail a pending lock checkout and subsequent attempts during pool backoff" do
      locks = Process.whereis(@locks)
      {:ok, lock} = AdvisoryLocks.try_advisory_lock(locks, 1)

      pool = lock_pool()
      :ok = :sys.suspend(pool)
      pending = Task.async(fn -> AdvisoryLocks.try_advisory_lock(locks, 2) end)
      stop_pool_during_checkout(pool, locks)

      assert {:error, :pool_unavailable} = Task.await(pending, 2_000)
      assert_receive {AdvisoryLocks, :lock_released, ^lock, :killed}
      assert {:error, :pool_unavailable} = AdvisoryLocks.try_advisory_lock(locks, 2)
    end

    test "should notify other owners when the pool dies during unlock" do
      locks = Process.whereis(@locks)
      {:ok, lock} = AdvisoryLocks.try_advisory_lock(locks, 1)
      pool = lock_pool()

      owner =
        Task.async(fn ->
          {:ok, _} = AdvisoryLocks.try_advisory_lock(locks, 2)
          :sys.suspend(pool)
        end)

      :ok = Task.await(owner)
      stop_pool_during_checkout(pool, locks)

      assert_receive {AdvisoryLocks, :lock_released, ^lock, :killed}
    end
  end

  describe "acquire same lock on different schemas" do
    setup do
      postgrex_config = Config.parsed(TestEventStore, :eventstore)

      public_schema =
        postgrex_config
        |> Keyword.put(:schema, "public")
        |> Config.default_postgrex_opts()

      conn1 = start_supervised!({Postgrex, public_schema}, id: :conn1)

      example_schema =
        postgrex_config
        |> Keyword.put(:schema, "example")
        |> Config.default_postgrex_opts()

      conn2 = start_supervised!({Postgrex, example_schema}, id: :conn2)

      [conn1: conn1, conn2: conn2, schema1: "public", schema2: "example"]
    end

    test "should acquire lock", %{conn1: conn1, conn2: conn2, schema1: schema1, schema2: schema2} do
      :ok = Storage.Lock.try_acquire_exclusive_lock(conn1, 1, schema: schema1)
      :ok = Storage.Lock.try_acquire_exclusive_lock(conn2, 1, schema: schema2)
    end
  end

  defp lock_pool do
    %{pid: pool} = :sys.get_state(@conn)
    pool
  end

  defp stop_pool_during_checkout(pool, locks) do
    Wait.until(fn ->
      {:messages, messages} = Process.info(pool, :messages)
      assert Enum.any?(messages, &match?({:db_connection, {^locks, _}, _}, &1))
    end)

    Process.exit(pool, :kill)
  end
end
