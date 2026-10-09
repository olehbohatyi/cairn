package cairn

import zio.Chunk

/**
 * The structural identity of a graph, as canonical text. It exists to be stored beside a run and
 * compared with the graph a later `Interpreter.run` is given: a node renamed, inserted or removed
 * under a reused `RunId` is otherwise silent, because the node that moved finds no checkpoint and
 * runs again (CLAUDE.md, Open decisions, graph identity under a reused `RunId`).
 *
 * The text is the identity. There is no stored hash: comparing the text is exact, and a hash
 * catches nothing the text does not.
 *
 * Format, version 1. UTF-8, no BOM, every line ends in LF, fields are separated by TAB.
 * {{{
 * cairn-graph-fingerprint 1
 * <position> TAB <kind>                 one line per node, parents first
 * <position> TAB effect TAB <schema>    an Effect also carries its output schema
 * }}}
 * `<position>` is a JSON array of the segments `Path.walk` gives (the node's ancestors' positional
 * tags, then its own id), for example `["s#0","flaky"]`; it is the segments and not the encoded
 * store key, so an operator reads the structure and not an escaped string. `<kind>` is one of
 * `effect seq fanout loop verify gate`. `<schema>` is a JSON string holding
 * `outputSchema.ast.toString`. Every string is written with `"` as `\"`, `\` as `\\`, and every
 * control character U+0000 to U+001F as `\u00xx` in lowercase hex: a newline is `\u000a`, never
 * `\n`, so there is one spelling of any text.
 *
 * Deliberately not in it: `Loop.max` and `Verify.timeout`, which tune a node without changing what
 * its checkpoint means. Not in it because it cannot be: anything inside a closure (`Effect.run`, a
 * prompt, the model, `maxTokens`, `FanOut.join`, `Loop.accept`, `Gate.when`, `Judge.check`), a
 * `Schema.transform`, and the output class's name. Two graphs that differ only in those have the
 * same text; a caller-supplied version is what would catch them.
 *
 * The schema is `ast.toString`, which is zio-schema's rendering and not a regular tree format, so
 * it is embedded and compared as opaque text and never parsed. `SchemaStrictnessSpec` pins the
 * rendering of each shape; a change to any of them means `Version` must be bumped.
 */
final case class Fingerprint private[cairn] (text: String)

object Fingerprint:

  /** Bump on any change to the text a graph produces, including a zio-schema rendering change. */
  val Version: Int = 1

  /** The most differences a mismatch carries; the rest are only counted. */
  val MaxShown: Int = 10

  private val HeaderPrefix = "cairn-graph-fingerprint "

  def of(graph: Node[?, ?, ?, ?]): Fingerprint =
    val lines = Path.walk(graph).map { positioned =>
      val position = positionText(positioned.path.segments :+ positioned.node.id.value)
      positioned.node match
        case e: Node.Effect[?, ?, ?, ?] =>
          s"$position\teffect\t${jsonString(e.outputSchema.ast.toString)}"
        case _: Node.Seq[?, ?, ?, ?, ?] => s"$position\tseq"
        case _: Node.FanOut[?, ?, ?, ?] => s"$position\tfanout"
        case _: Node.Loop[?, ?, ?, ?] => s"$position\tloop"
        case _: Node.Verify[?, ?, ?, ?] => s"$position\tverify"
        case _: Node.Gate[?, ?, ?, ?] => s"$position\tgate"
    }
    Fingerprint((s"$HeaderPrefix$Version" +: lines).mkString("", "\n", "\n"))

  /**
   * A position as the text writes it: the JSON array of its segments. The one renderer, shared by
   * the text and by anything that must match a position against it, so the two cannot drift.
   */
  private[cairn] def positionText(segments: Iterable[String]): String =
    segments.map(jsonString).mkString("[", ",", "]")

  /**
   * The positions, as `positionText` writes them, of the `gate` lines of a stored text. For the
   * check that a decision names a gate the run is bound to. `Left` when the text is not one this
   * build can read, with the same classification `compare` gives.
   */
  private[cairn] def gatePositions(stored: String): Either[Comparison, Set[String]] =
    readHeader(stored) match
      case Left(reason) => Left(Comparison.Unreadable(reason))
      case Right(version) if version != Version => Left(Comparison.FormatChanged(version, Version))
      case Right(_) =>
        readEntries(stored).left
          .map(Comparison.Unreadable(_))
          .map(_.collect { case e if e.kind == "gate" => e.position }.toSet)

  /** One difference between a stored text and the current graph, at the level of positions. */
  enum Difference:
    /** In the stored text, not in the current graph. `position` is the array as written. */
    case Missing(position: String)

    /** In the current graph, not in the stored text. */
    case Extra(position: String)

    /**
     * At the same position, a different `field` (`kind` or `schema`); `was` and `now` as written.
     */
    case Changed(position: String, field: String, was: String, now: String)

  enum Comparison:
    case Same

    /** The stored text is another format version, older or newer: not comparable, never adopted. */
    case FormatChanged(stored: Int, current: Int)

    /**
     * The stored text is not a fingerprint this code can read. `reason` names the first problem.
     */
    case Unreadable(reason: String)

    /** At most [[MaxShown]] differences, and how many more there were. */
    case Different(shown: Chunk[Difference], hidden: Int)

  final private case class Entry(position: String, kind: String, schema: Option[String])

  /**
   * The version is read from the header and compared first, and the node lines are read only when
   * it is this code's own: a text of another version may lay its lines out differently, and must be
   * reported as `FormatChanged`, not as an unreadable text. Within one version, differences come
   * out `Missing` and `Changed` in the stored text's order, then `Extra` in the current graph's, so
   * a cap can be filled before any `Extra` shows.
   */
  def compare(stored: String, current: Fingerprint): Comparison =
    readHeader(stored) match
      case Left(reason) => Comparison.Unreadable(reason)
      case Right(storedVersion) if storedVersion != Version =>
        Comparison.FormatChanged(storedVersion, Version)
      case Right(_) =>
        (readEntries(stored), readEntries(current.text)) match
          case (Left(reason), _) => Comparison.Unreadable(reason)
          // Unreachable: `of` always writes a parseable text with distinct positions. Kept so an
          // impossible state is a value and not an exception (CLAUDE.md invariant #3).
          case (_, Left(reason)) => Comparison.Unreadable(s"current graph: $reason")
          case (Right(was), Right(now)) => differences(was, now)

  private def differences(was: Vector[Entry], now: Vector[Entry]): Comparison =
    val nowByPosition = now.map(e => e.position -> e).toMap
    val wasPositions = was.map(_.position).toSet
    val fromStored = was.flatMap { old =>
      nowByPosition.get(old.position) match
        case None => Vector(Difference.Missing(old.position))
        // A different kind explains a different schema (an Effect that became a Seq has none),
        // so only the kind is reported.
        case Some(cur) if old.kind != cur.kind =>
          Vector(Difference.Changed(old.position, "kind", old.kind, cur.kind))
        case Some(cur) if old.schema != cur.schema =>
          Vector(
            Difference.Changed(
              old.position,
              "schema",
              old.schema.getOrElse("(none)"),
              cur.schema.getOrElse("(none)")
            )
          )
        case Some(_) => Vector.empty
    }
    val extras =
      now.filterNot(e => wasPositions.contains(e.position)).map(e => Difference.Extra(e.position))
    val all = fromStored ++ extras
    if all.isEmpty then Comparison.Same
    else
      Comparison.Different(Chunk.fromIterable(all.take(MaxShown)), math.max(0, all.size - MaxShown))

  private def lines(text: String): Vector[String] =
    val split = text.split("\n", -1).toVector
    if split.lastOption.contains("") then split.dropRight(1) else split

  private def readHeader(text: String): Either[String, Int] =
    for
      header <- lines(text).headOption.toRight("empty text")
      version <-
        if header.startsWith(HeaderPrefix) then
          header.drop(HeaderPrefix.length).toIntOption.toRight(s"bad header: $header")
        else Left(s"not a fingerprint: $header")
    yield version

  private def readEntries(text: String): Either[String, Vector[Entry]] =
    lines(text).drop(1).foldLeft[Either[String, Vector[Entry]]](Right(Vector.empty)) { (acc, line) =>
      acc.flatMap { done =>
        val parsed = line.split("\t", -1).toList match
          case position :: kind :: Nil => Right(Entry(position, kind, None))
          case position :: kind :: schema :: Nil => Right(Entry(position, kind, Some(schema)))
          case _ => Left(s"bad node line: $line")
        parsed.flatMap { entry =>
          if done.exists(_.position == entry.position) then
            Left(s"duplicate position: ${entry.position}")
          else Right(done :+ entry)
        }
      }
    }

  /** `"` plus the text with `"`, `\` and every control character escaped, plus `"`. */
  private def jsonString(text: String): String =
    val out = new StringBuilder(text.length + 2)
    out.append('"')
    text.foreach {
      case '"' => out.append("\\\"")
      case '\\' => out.append("\\\\")
      case c if c < 0x20 => out.append("\\u").append(f"${c.toInt}%04x")
      case c => out.append(c)
    }
    out.append('"')
    out.toString
