defmodule Modbuv.Model.Shared do
  @moduledoc """
  Agent that holds the Server/Slave DB.
  """

  alias Modbuv.Model

  @spec start_link(map(), keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(model, opts \\ []) do
    Agent.start_link(fn -> model end, opts)
  end

  @spec state(pid()) :: map()
  def state(pid), do: Agent.get(pid, & &1)

  @doc "Checks in O(1) whether `unit` exists in the shared model without copying the full model map."
  @spec has_unit?(pid(), term()) :: boolean()
  def has_unit?(pid, unit), do: Agent.get(pid, &Map.has_key?(&1, unit))

  @doc "Returns the list of unit IDs present in the shared model without copying register values."
  @spec unit_ids(pid()) :: [term()]
  def unit_ids(pid), do: Agent.get(pid, &Map.keys/1)

  @spec apply(pid(), tuple(), Model.region()) :: term()
  def apply(pid, frame, region) do
    Agent.get_and_update(pid, fn model -> Model.apply(model, frame, region) end)
  end

  @spec put_registers(pid(), 0..255, :hr | :ir, 0..65535, [0..65535]) ::
          :ok | {:error, :einval | :eaddr}
  def put_registers(pid, unit, region, start_address, values) do
    Agent.get_and_update(pid, fn model ->
      Model.put_registers(model, unit, region, start_address, values)
    end)
  end

  @spec stop(pid()) :: :ok
  def stop(pid), do: Agent.stop(pid)
end
