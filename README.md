OtpGo
-----

OtpGo is an OTP (Online Theme Park) server written in [Go](https://go.dev/).

Its goal is to implement the original OTP messages and to maintain accuracy with the original Disney MMO clients: Toontown Online, Pirates of the Caribbean Online,
World of Cars Online, and Pixie Hollow.  It is based on nosyliam's unfinished [AstronGo project](https://github.com/nosyliam/AstronGo/), but heavily modified to support our goals.

This project uses [GopherLua](https://github.com/yuin/gopher-lua) to implement a Lua5.1(+ goto statement in Lua5.2) VM which can be used to extand functionaility of OtpGo by writing your own Client message handler or game-specific custom roles.

[Astron's Readme](https://github.com/Astron/Astron/blob/master/README.md#overview) provides a really good description at how the OTP server works internally.

The entire documentation and unit tests is pretty much a TODO right now, but it'll get it done eventually so please, pardon our dust.

## Build Tags

This project will build all the components by default (Message Director is manditory and will always be included), but can be omitted by the build by supplying build tags to your `go build` command.

For example: running `go build -tags no_stateserver,no_dbserver,no_eventlogger,no_luarole` will build only the Client Agent.

You can also use it to omit certain backends used by the Database Server, for example: running `go build -tags no_mongodb` will not build the MongoDB backend, leaving the others available.

The compatible build tags is as follows:

`no_clientagent` omits the Client Agent

`no_stateserver` omits the State Server (and Database-State Server)

`no_dbserver` omits the Database Server and its backends

`no_eventlogger` omits the Event Logger

`no_luarole` omits the ability to create  game-specific roles using Lua.

`no_mongodb` omits the MongoDB backend.

`no_yaml` omits the YAML backend.

`no_mysql` omits the MySQL backend.

`no_postgres` omits the PostgreSQL backend.

`no_websocket` omits WebSocket support from the Client Agent.

`no_redis` omits Redis support from Lua roles.

## Projects using OtpGo ##
[Open Toontown](https://github.com/open-toontown/open-toontown) (Open source Toontown project based on the latest version of Disney's Toontown Online (sv1.0.47.38))

[Mewtwo](https://gitlab.com/sunrisemmos/Mewtwo) ([Sunrise Games'](https://sunrise.games/) Toontown servers)

[Dialga](https://github.com/WorldOfCarsRE/game-server) ([Sunrise Games'](https://sunrise.games/) World of Cars Online servers)

[Gyarados](https://gitlab.com/sunrisemmos/pirates/game) ([Sunrise Games'](https://sunrise.games/) Pirates of the Caribbean Online servers)

[Clefairy](https://github.com/PixieHollowRE/game-server) ([Sunrise Games'](https://sunrise.games/) Pixie Hollow servers)
