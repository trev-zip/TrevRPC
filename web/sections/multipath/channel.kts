val channel =
    RpcChannel(
        "https://rpc.example.com",
        RpcChannelOptions(multipath = true),
    )
channel.followNetwork(context)
