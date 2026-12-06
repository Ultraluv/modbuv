defmodule Modbuv.RequestCallbacks do
  @moduledoc false

  alias Modbuv.Model.Shared

  def validate(params) do
    Enum.reduce_while([:read_registers, :read_callback, :write_callback], :ok, fn key, :ok ->
      case Keyword.get(params, key) do
        nil -> {:cont, :ok}
        callback when is_function(callback, 1) -> {:cont, :ok}
        value -> {:halt, {:error, {invalid_option(key), value}}}
      end
    end)
  end

  defp invalid_option(:read_registers), do: :invalid_read_registers
  defp invalid_option(:read_callback), do: :invalid_read_callback
  defp invalid_option(:write_callback), do: :invalid_write_callback

  def execute({unit, {fc, direction, width}, address, argument} = frame, region, state) do
    quantity = quantity(direction, argument)

    with :ok <- validate_quantity(direction, region, width, quantity),
         :ok <- validate_address(address, quantity) do
      request = %{
        unit_id: unit,
        function_code: fc,
        region: region,
        address: address,
        quantity: quantity
      }

      case dispatch(direction, width, request, argument, state) do
        :default -> Shared.apply(state.model_pid, frame, region)
        result -> result
      end
    end
  end

  defp validate_quantity(:r, region, width, count) do
    region_limit = if region in [:c, :i], do: 2_000, else: 125
    # A register response can fit at most 125 values in a 253-byte PDU.
    limit = if width == :reg, do: min(region_limit, 125), else: region_limit

    if is_integer(count) and count >= 1 and count <= limit,
      do: :ok,
      else: {:error, :einval}
  end

  defp validate_quantity(:w, _region, width, count) do
    limit = if width == :bit, do: 1_968, else: 123

    if is_integer(count) and count >= 1 and count <= limit,
      do: :ok,
      else: {:error, :einval}
  end

  defp validate_address(address, quantity) when address + quantity <= 65_536, do: :ok
  defp validate_address(_address, _quantity), do: {:error, :eaddr}

  defp quantity(:r, count), do: count
  defp quantity(:w, values) when is_list(values), do: length(values)
  defp quantity(:w, _value), do: 1

  defp dispatch(:r, width, request, _argument, %{read_callback: callback})
       when is_function(callback, 1) do
    invoke_read(callback, Map.put(request, :width, width), width)
  end

  defp dispatch(:r, :reg, %{region: region} = request, _argument, %{read_registers: callback})
       when is_function(callback, 1) and region in [:hr, :ir] do
    case invoke_read(callback, request, :reg) do
      :default -> {:error, :edevice}
      {:error, reason} when reason in [:efun, :einval] -> {:error, :edevice}
      result -> result
    end
  end

  defp dispatch(:w, width, request, argument, %{write_callback: callback})
       when is_function(callback, 1) do
    request = Map.merge(request, %{width: width, values: List.wrap(argument)})

    case invoke(callback, request) do
      :ok -> {:ok, nil}
      :default -> :default
      {:error, reason} -> normalize_error(reason)
      _other -> {:error, :edevice}
    end
  end

  defp dispatch(_direction, _width, _request, _argument, _state), do: :default

  defp invoke_read(callback, request, width) do
    max_value = if width == :bit, do: 1, else: 65_535

    case invoke(callback, request) do
      {:ok, values} when is_list(values) and length(values) == request.quantity ->
        if Enum.all?(values, &(is_integer(&1) and &1 in 0..max_value)) do
          {:ok, values}
        else
          {:error, :edevice}
        end

      :default ->
        :default

      {:error, reason} ->
        normalize_error(reason)

      _other ->
        {:error, :edevice}
    end
  end

  defp normalize_error(reason) when reason in [:illegal_function, :efun], do: {:error, :efun}

  defp normalize_error(reason) when reason in [:illegal_data_address, :eaddr],
    do: {:error, :eaddr}

  defp normalize_error(reason) when reason in [:illegal_data_value, :einval],
    do: {:error, :einval}

  defp normalize_error(_reason), do: {:error, :edevice}

  defp invoke(callback, request) do
    callback.(request)
  catch
    _, _ -> {:error, :edevice}
  end
end
