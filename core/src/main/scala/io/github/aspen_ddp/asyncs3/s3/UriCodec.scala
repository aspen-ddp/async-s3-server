package io.github.aspen_ddp.asyncs3.s3

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8

object UriCodec:

  /** Percent-decodes `s`, a byte string (one char per byte, as in `HttpRequest.rawPath`), as UTF-8: escaped and
    * unescaped bytes alike. `None` for a `%` not followed by two hex digits, a char above U+00FF, or bytes that
    * are not valid UTF-8. `+` becomes a space only when `plusIsSpace` (query strings, as rgw decodes them).
    */
  def decode(s: String, plusIsSpace: Boolean): Option[String] =
    val out = new ByteArrayOutputStream(s.length)
    var i = 0
    while i < s.length do
      s.charAt(i) match
        case '%' =>
          if i + 2 >= s.length then return None
          val hi = hexDigit(s.charAt(i + 1))
          val lo = hexDigit(s.charAt(i + 2))
          if hi < 0 || lo < 0 then return None
          out.write(hi * 16 + lo)
          i += 3
        case '+' if plusIsSpace =>
          out.write(' ')
          i += 1
        case c =>
          if c > 0xFF then return None
          out.write(c)
          i += 1
    val decoder = UTF_8.newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try Some(decoder.decode(ByteBuffer.wrap(out.toByteArray)).toString)
    catch case _: CharacterCodingException => None

  /** The value of an ASCII hex digit, else -1 (`Character.digit` also accepts non-ASCII digits). */
  private def hexDigit(c: Char): Int =
    if c >= '0' && c <= '9' then c - '0'
    else if c >= 'a' && c <= 'f' then c - 'a' + 10
    else if c >= 'A' && c <= 'F' then c - 'A' + 10
    else -1
