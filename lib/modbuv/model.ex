defmodule Modbuv.Model do
  @moduledoc """
  Pure functions over the Server/Slave DB:
  `%{slave_id => %{{region, address} => value}}`.
  """

  @type region :: :c | :i | :hr | :ir

  @spec apply(map(), tuple(), region()) :: {term(), map()}
  def apply(model, {slave, {_fc, :r, _width}, address, count}, region) do
    reads(model, {slave, region, address, count})
  end

  def apply(model, {slave, {_fc, :w, _width}, address, value}, region)
      when is_integer(value) do
    write(model, {slave, region, address, value})
  end

  def apply(model, {slave, {_fc, :w, _width}, address, values}, region)
      when is_list(values) do
    writes(model, {slave, region, address, values})
  end

  def apply(model, _frame, _region), do: {nil, model}

  @doc """
  Atomically updates a contiguous block of 16-bit registers (`:hr` or `:ir`) for
  `unit` starting at `start_address`. Validates unit, region, address bounds,
  16-bit values, and target address existence before committing.
  """
  @spec put_registers(map(), 0..255, :hr | :ir, 0..65535, [0..65535]) ::
          {:ok | {:error, :einval | :eaddr}, map()}
  def put_registers(model, unit, region, start_address, values)
      when is_map(model) and is_integer(unit) and unit in 0..255 and region in [:hr, :ir] and
             is_integer(start_address) and start_address in 0..65535 and is_list(values) and
             values != [] do
    count = length(values)

    cond do
      start_address + count - 1 > 65_535 ->
        {{:error, :einval}, model}

      not Enum.all?(values, &(is_integer(&1) and &1 in 0..65_535)) ->
        {{:error, :einval}, model}

      not Map.has_key?(model, unit) ->
        {{:error, :eaddr}, model}

      true ->
        unit_map = Map.fetch!(model, unit)

        case replace_registers(unit_map, region, start_address, values) do
          {:ok, new_unit_map} ->
            {:ok, Map.put(model, unit, new_unit_map)}

          {:error, :eaddr} ->
            {{:error, :eaddr}, model}
        end
    end
  end

  def put_registers(model, _unit, _region, _start_address, _values) do
    {{:error, :einval}, model}
  end

  defp replace_registers(unit_map, region, start_address, values) do
    values
    |> Enum.with_index(start_address)
    |> Enum.reduce_while({:ok, unit_map}, fn {value, addr}, {:ok, acc} ->
      key = {region, addr}

      if Map.has_key?(acc, key) do
        {:cont, {:ok, Map.put(acc, key, value)}}
      else
        {:halt, {:error, :eaddr}}
      end
    end)
  end

  defp reads(model, {slave, region, address, count}) do
    if Map.has_key?(model, slave) do
      try do
        map = Map.fetch!(model, slave)

        values =
          for index <- 0..(count - 1)//1 do
            Map.fetch!(map, {region, address + index})
          end

        {{:ok, values}, model}
      rescue
        _ -> {{:error, :eaddr}, model}
      end
    else
      {nil, model}
    end
  end

  defp write(model, {slave, region, address, value}) do
    if Map.has_key?(model, slave) do
      try do
        map = Map.fetch!(model, slave)
        new_map = Map.replace!(map, {region, address}, value)
        {{:ok, nil}, Map.put(model, slave, new_map)}
      rescue
        _ -> {{:error, :eaddr}, model}
      end
    else
      {nil, model}
    end
  end

  defp writes(model, {slave, region, address, values}) do
    if Map.has_key?(model, slave) do
      try do
        map = Map.fetch!(model, slave)

        new_map =
          values
          |> Enum.with_index(address)
          |> Enum.reduce(map, fn {value, addr}, acc ->
            Map.replace!(acc, {region, addr}, value)
          end)

        {{:ok, nil}, Map.put(model, slave, new_map)}
      rescue
        _ -> {{:error, :eaddr}, model}
      end
    else
      {nil, model}
    end
  end
end
