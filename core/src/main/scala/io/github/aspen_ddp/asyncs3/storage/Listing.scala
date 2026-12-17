package io.github.aspen_ddp.asyncs3.storage

/** An item of a listing page: an entry (an object, say) or a common prefix. */
enum Listed[+A]:
  case Entry(key: String, value: A)
  case CommonPrefix(prefix: String)

/** One page of a listing: its entries and common prefixes in key order, and whether more items follow. */
final case class ListingPage[A](items: Vector[Listed[A]], truncated: Boolean):
  def entries: Vector[A] = items.collect { case Listed.Entry(_, v) => v }

  def commonPrefixes: Vector[String] = items.collect { case Listed.CommonPrefix(p) => p }

  /** The last item's key or prefix, when the page is truncated: the `after` of the next page. */
  def nextAfter: Option[String] =
    if !truncated then None
    else
      items.lastOption.map:
        case Listed.Entry(k, _) => k
        case Listed.CommonPrefix(p) => p

/** The delimiter-grouping helper for backends that can scan their keys in order (the `ListObjectsRequest`
  * contract). A backend seeks to `start(prefix, after)` and hands the entries from there to `page`.
  */
object Listing:

  /** Strings in the order of their UTF-8 bytes, which is code-point order. `String.compareTo` compares UTF-16 code
    * units, which puts U+10000 and above (surrogate pairs) before U+E000-U+FFFF.
    */
  val Utf8Order: Ordering[String] = new Ordering[String]:
    def compare(a: String, b: String): Int =
      val n = math.min(a.length, b.length)
      var i = 0
      while i < n do
        val x = a.charAt(i)
        val y = b.charAt(i)
        if x != y then return rank(x) - rank(y)
        i += 1
      a.length - b.length

  // Moves surrogates (U+D800-U+DFFF) above U+E000-U+FFFF; a differing surrogate decides like its code point.
  private def rank(c: Char): Int =
    if c < 0xD800 then c else if c < 0xE000 then c + 0x2000 else c - 0x800

  /** Where a scan in `Utf8Order` may start (inclusive): the greater of `prefix` and `after`. */
  def start(prefix: String, after: Option[String]): String =
    after.filter(a => Utf8Order.gt(a, prefix)).getOrElse(prefix)

  /** One page of the listing of `entries`: sorted by key in `Utf8Order`, keys distinct, starting anywhere at or
    * before `start(prefix, after)`. Lists the keys starting with `prefix` and greater than `after`; if `after`,
    * past `prefix`, contains the delimiter, the keys of that group are skipped too. With a (non-empty)
    * delimiter, keys whose rest after `prefix` contains it are listed once, as the common prefix up to and including
    * it. At most `maxKeys` items; `truncated` if another one follows (`maxKeys` 0: empty, not truncated). Reads
    * no further than it must: up to the first key past `prefix`, or the first item past a full page.
    */
  def page[A](entries: Iterator[(String, A)], prefix: String, delimiter: Option[String], after: Option[String],
    maxKeys: Int): ListingPage[A] =
    require(maxKeys >= 0, s"maxKeys must not be negative: $maxKeys")
    val delim = delimiter.filter(_.nonEmpty)
    def groupOf(key: String): Option[String] =
      if !key.startsWith(prefix) then None
      else
        delim.flatMap: d =>
          val i = key.indexOf(d, prefix.length)
          if i < 0 then None else Some(key.substring(0, i + d.length))
    val items = Vector.newBuilder[Listed[A]]
    var count = 0
    var truncated = false
    var group = after.flatMap(groupOf) // the group last returned (or `after`'s): its keys are skipped
    var done = maxKeys == 0
    while !done && entries.hasNext do
      val (key, value) = entries.next()
      if Utf8Order.lt(key, prefix) || after.exists(a => Utf8Order.lteq(key, a)) then ()
      else if !key.startsWith(prefix) then done = true
      else if group.exists(key.startsWith) then ()
      else if count == maxKeys then
        truncated = true
        done = true
      else
        count += 1
        groupOf(key) match
          case Some(g) =>
            items += Listed.CommonPrefix(g)
            group = Some(g)
          case None => items += Listed.Entry(key, value)
    ListingPage(items.result(), truncated)
