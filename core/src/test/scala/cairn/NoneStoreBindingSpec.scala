package cairn

import zio.test.*

/**
 * `CheckpointStore.none` remembers nothing, so against it every run is fresh and the graph guard is
 * a no-op. `InterpreterSpec` runs against it and relies on exactly that.
 */
object NoneStoreBindingSpec extends ZIOSpecDefault:
  def spec = suite("CheckpointStore.none and run bindings")(
    test("every bind is Fresh, whatever the text, and nothing is ever bound") {
      for
        first <- CheckpointStore.none.bindRun(RunId("r"), Bound("fp-a", None))
        second <- CheckpointStore.none.bindRun(RunId("r"), Bound("fp-b", None))
        bound <- CheckpointStore.none.runBinding(RunId("r"))
      yield assertTrue(first == Binding.Fresh, second == Binding.Fresh, bound.isEmpty)
    }
  )
