defmodule Modbuv.Tcp.Server.Supervisor do
  @moduledoc false

  use DynamicSupervisor

  @init_keys [:max_children, :max_restarts, :max_seconds, :extra_arguments]

  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts \\ []) do
    {init_opts, gen_opts} = Keyword.split(opts, @init_keys)
    DynamicSupervisor.start_link(__MODULE__, init_opts, gen_opts)
  end

  @impl true
  def init(init_opts) do
    DynamicSupervisor.init(Keyword.merge([strategy: :one_for_one], init_opts))
  end
end
