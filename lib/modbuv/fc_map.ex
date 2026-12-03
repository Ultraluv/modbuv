defmodule Modbuv.FcMap do
  @moduledoc """
  Server/Slave function-code registry: maps a numeric function code to the
  direction, data width, address region, and (for writes) single/multi layout.

  ### Write Layouts (`:single` vs `:multi`)
  - **Modbus TCP**: The MBAP header provides the exact PDU byte length, so custom
    write function codes automatically parse both single-write (4-byte body) and
    multi-write (`5 + byte_count` body) requests regardless of the layout tag.
  - **Modbus RTU**: Serial stream framing in `Modbuv.Rtu.Framer` relies on the
    function code to determine expected frame length. For RTU, you must register
    the code explicitly as `:single` (fixed 8-byte ADU) or `:multi` (variable
    length derived from `byte_count`).
  """

  @regions [:c, :i, :hr, :ir]
  @widths [:bit, :reg]

  @default %{
    1 => {:r, :bit, :c},
    2 => {:r, :bit, :i},
    3 => {:r, :reg, :hr},
    4 => {:r, :reg, :ir},
    5 => {:w, :bit, :c, :single},
    6 => {:w, :reg, :hr, :single},
    15 => {:w, :bit, :c, :multi},
    16 => {:w, :reg, :hr, :multi}
  }

  @spec default() :: map()
  def default, do: @default

  @doc "Merges overrides into the base map (defaults to `@default`). Overrides must have integer keys in 1..127 and valid entries."
  @spec merge(map(), map()) :: map()
  def merge(base \\ @default, overrides) when is_map(base) and is_map(overrides) do
    Enum.each(overrides, fn {fc, entry} -> validate!(fc, entry) end)
    Map.merge(base, overrides)
  end

  @doc "Validates and returns `entries` as a complete function-code whitelist without merging `@default`."
  @spec replace(map()) :: map()
  def replace(entries) when is_map(entries) do
    Enum.each(entries, fn {fc, entry} -> validate!(fc, entry) end)
    entries
  end

  @doc false
  @spec build(map(), :merge | :replace, map()) :: {:ok, map()} | {:error, term()}
  def build(entries, mode \\ :merge, base \\ @default)

  def build(entries, :merge, base) when is_map(entries) and is_map(base) do
    {:ok, merge(base, entries)}
  rescue
    e in ArgumentError -> {:error, {:invalid_fc_map, Exception.message(e)}}
  end

  def build(entries, :replace, _base) when is_map(entries) do
    {:ok, replace(entries)}
  rescue
    e in ArgumentError -> {:error, {:invalid_fc_map, Exception.message(e)}}
  end

  def build(entries, _mode, _base) when not is_map(entries) do
    {:error, {:invalid_fc_map, entries}}
  end

  def build(_entries, mode, _base) do
    {:error, {:invalid_fc_map_mode, mode}}
  end

  @doc false
  def build_unit_maps(unit_maps, unit_range) when is_map(unit_maps) do
    Enum.reduce_while(unit_maps, {:ok, %{}}, fn {unit, entries}, {:ok, acc} ->
      if unit in unit_range do
        case build(entries, :replace) do
          {:ok, map} -> {:cont, {:ok, Map.put(acc, unit, map)}}
          {:error, reason} -> {:halt, {:error, {:invalid_unit_fc_map, unit, reason}}}
        end
      else
        {:halt, {:error, {:invalid_unit_fc_map_unit, unit}}}
      end
    end)
  end

  def build_unit_maps(unit_maps, _unit_range), do: {:error, {:invalid_unit_fc_maps, unit_maps}}

  @doc false
  def for_unit(fc_map, unit_fc_maps, unit), do: Map.get(unit_fc_maps, unit, fc_map)

  @spec lookup(map(), integer()) :: {:ok, tuple()} | :error
  def lookup(map, fc), do: Map.fetch(map, fc)

  defp validate!(fc, entry) when is_integer(fc) and fc in 1..127 do
    validate_entry!(entry)
  end

  defp validate!(_fc, _entry) do
    raise ArgumentError, "fc_map keys must be integers in 1..127"
  end

  defp validate_entry!({:r, width, region})
       when width in @widths and region in @regions,
       do: :ok

  defp validate_entry!({:w, width, region, mode})
       when width in @widths and region in @regions and mode in [:single, :multi],
       do: :ok

  defp validate_entry!(_entry) do
    raise ArgumentError, "invalid fc_map entry"
  end
end
