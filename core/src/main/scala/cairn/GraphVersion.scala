package cairn

import zio.*

/**
 * A caller's name for a graph and its version, bound to a run beside the graph's structural
 * [[Fingerprint]]. The fingerprint cannot see inside a closure (a prompt, a model, a join), so two
 * graphs that differ only there fingerprint the same; a version the caller bumps is what tells them
 * apart. Both parts are compared, so a run bound under `("claims", "3")` is refused a graph given
 * as `("fraud", "3")`.
 *
 * Blank parts are rejected at construction, so `Some(GraphVersion)` can never be confused with
 * `None`, and so is a NUL, which a Postgres `TEXT` column cannot hold.
 */
final case class GraphVersion private (name: String, version: String)

object GraphVersion:

  def of(name: String, version: String): Either[String, GraphVersion] =
    def bad(s: String): Boolean = s.isBlank || s.contains('\u0000')
    if bad(name) then Left("a graph name must not be blank or contain a NUL")
    else if bad(version) then Left("a graph version must not be blank or contain a NUL")
    else Right(new GraphVersion(name, version))

  /**
   * Read-only configuration, set only through [[within]], whose `locally` restores it. The same
   * shape as `Budget.ref`: not state, and not part of any node, so it does not touch the
   * determinism boundary.
   */
  private[cairn] val ref: FiberRef[Option[GraphVersion]] =
    Unsafe.unsafely(FiberRef.unsafe.make(Option.empty[GraphVersion]))

  /** Run `run` with `graphVersion` supplied to every `Interpreter.run` and `GraphBinding` call. */
  def within[R, E, A](graphVersion: GraphVersion)(run: ZIO[R, E, A]): ZIO[R, E, A] =
    ref.locally(Some(graphVersion))(run)
