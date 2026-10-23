package cairn

import zio.*

import java.io.{ByteArrayOutputStream, DataOutputStream}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/**
 * The key of the node body that is executing, for a caller to hand to a provider that deduplicates
 * on one (Stripe, an upsert on a unique column). It covers the open window the library cannot
 * close: a body whose side effect landed but whose checkpoint did not runs again, and the run
 * recomputes the same position and the same attempt, so the body sees the same key again.
 *
 * It is a function of `(runId, store key, attempt)` and of nothing else: not of the clock, not of a
 * random value, not of the process. The store key is the qualified key the checkpoint already uses,
 * so two nodes that share a literal id at different positions get different keys, and the key of an
 * `accept` or a `judge` is its own verdict key's. `attempt` is the logical loop iteration, the
 * number that already separates checkpoint rows, so a crash and resume reproduces it.
 *
 * **The format is a stability promise.** A key is `cairn1-` followed by 64 lowercase hex
 * characters, the SHA-256 of an injective, length-prefixed encoding of the three parts. Changing
 * any of it makes every run in flight produce keys a provider has not seen, which it reads as new
 * requests, so a change is a breaking one and gets a new version prefix (`cairn2-`), never a silent
 * change.
 *
 * Not covered: a replay (the body does not run, so there is no key to need); a provider that does
 * not honour keys; a key the provider has already forgotten (a long suspension); a body that
 * ignores it. `store.delete(runId)` followed by a restart under the same `RunId` reproduces the
 * same keys, by design, so a deliberate redo needs a new `RunId`. A `rebind` that moves a node
 * moves its key.
 */
final case class IdempotencyKey private[cairn] (value: String):
  override def toString: String = value

object IdempotencyKey:

  /** The prefix of every key, and the format's version. */
  val Version: String = "cairn1"

  /**
   * The key of the node body running on this fiber, or `None` outside one: from a fiber that is not
   * inside an interpreter run, or when a node's `run` is called directly. A body that needs the key
   * and finds none is being run outside the interpreter, which is not an error.
   */
  def current: UIO[Option[IdempotencyKey]] = ref.get

  /**
   * Read-only configuration, set only through [[within]] and so restored on success, failure and
   * interruption: the discipline of `Cost.ref` and `Budget.ref`. Nothing public sets it.
   */
  private[cairn] val ref: FiberRef[Option[IdempotencyKey]] =
    Unsafe.unsafely(FiberRef.unsafe.make(Option.empty[IdempotencyKey]))

  private[cairn] def within[R, E, A](key: IdempotencyKey)(run: ZIO[R, E, A]): ZIO[R, E, A] =
    ref.locally(Some(key))(run)

  /**
   * The key for one execution position: what the interpreter sets around the body on a cache miss.
   */
  private[cairn] def derive(runId: RunId, storeKey: NodeId, attempt: Attempt): IdempotencyKey =
    val bytes = ByteArrayOutputStream()
    val out = DataOutputStream(bytes)
    def field(text: String): Unit =
      val encoded = text.getBytes(StandardCharsets.UTF_8)
      out.writeInt(encoded.length)
      out.write(encoded)
    field(runId.value)
    field(storeKey.value)
    out.writeInt(attempt.value)
    out.flush()
    val digest = MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray)
    IdempotencyKey(s"$Version-${digest.map(b => f"${b & 0xff}%02x").mkString}")
