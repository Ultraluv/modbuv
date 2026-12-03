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

    if address + quantity > 65_536 do
      {:error, :eaddr}
    else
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
      {:error, :einval} -> {:error, :edevice}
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
