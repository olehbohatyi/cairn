package cairn.examples

import cairn.*
import cairn.examples.ClaimsExample.*
import cairn.store.postgres.*
import cairn.testkit.RecordingLlmClient
import zio.*

/**
 * Run by `ClaimsAcceptanceSpec` in a second JVM: the SMALL claim against Postgres, leased for a
 * short time, with `settle` printing `READY` and then blocking forever. The parent kills this
 * process with SIGKILL on `READY`, so its lease is never released. Arguments: jdbc url, user,
 * password, run id, fixture path, lease in milliseconds.
 */
object KillableRun extends ZIOAppDefault:

  def run =
    for
      args <- getArgs
      url = args(0)
      user = args(1)
      password = args(2)
      runId = RunId(args(3))
      fixture = args(4)
      leaseMillis = args(5).toLong
      mode = if args.length > 6 then args(6) else "settle"
      lease <- ZIO
        .fromEither(
          RunLease.of(
            lease = leaseMillis.millis,
            holder = "child",
            renewEvery = Some((leaseMillis / 3).millis),
            allowShortLease = true
          )
        )
        .mapError(new RuntimeException(_))
      // mode "key" prints the key the settle body sees before READY, so the parent can compare it with
      // the key the survivor's body sees after the kill (`IdempotencyKey`, ClaimsAcceptanceSpec P35)
      printKey =
        IdempotencyKey.current.flatMap(k =>
          Console.printLine(s"KEY ${k.fold("none")(_.value)}").orDie
        )
      hooks = Hooks.none.copy(beforeSettle = (if mode == "key" then printKey
                                              else
                                                ZIO.unit
      ) *> Console.printLine("READY").orDie *> ZIO.never)
      _ <- ZIO.scoped {
        for
          store <- PostgresStore
            .layer(PostgresConfig(url, user, password, maxPoolSize = 4))
            .build
            .map(_.get[CheckpointStore])
          llm <- RecordingLlmClient.replay(fixture).build
          env = llm ++ ZEnvironment(store)
          _ <-
            if mode == "suspended" then
              RunLease
                .within(lease)(Interpreter.runOrSuspend(build(Hooks.none), big, runId))
                .provideEnvironment(env)
                .flatMap(r =>
                  Console.printLine(if r.isLeft then "SUSPENDED" else "UNEXPECTED").orDie
                ) *>
                ZIO.never
            else
              RunLease
                .within(lease)(Interpreter.runOrSuspend(build(hooks), small, runId))
                .provideEnvironment(env)
        yield ()
      }
    yield ()
