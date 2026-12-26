package io.github.aspen_ddp.asyncs3.s3

import scala.concurrent.Promise
import scala.concurrent.duration.FiniteDuration

/** A timer the test fires: `asked` holds the delays asked for, `fire()` ends the oldest one still waiting, and one
  * cancelled waits no more. For a test whose futures all run on its own thread.
  */
class ManualTimer:
  var asked = Vector.empty[FiniteDuration]
  private var waiting = Vector.empty[Promise[Unit]]
  def pending: Int = waiting.size
  def fire(): Unit =
    val first = waiting.head
    waiting = waiting.tail
    first.success(())
  def apply(delay: FiniteDuration): KeepAlive.Timer =
    asked :+= delay
    val p = Promise[Unit]()
    waiting :+= p
    KeepAlive.Timer(p.future, () => waiting = waiting.filterNot(_ eq p))
