package io.github.aspen_ddp.asyncs3.s3

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets.UTF_8

object UriCodec:

  /** Percent-decodes `s` as UTF-8. `None` for a `%` not followed by two hex digits, or bytes that are not valid
    * UTF-8. `+` becomes a space only when `plusIsSpace` (query strings, as rgw decodes them).
    */
  def decode(s: String, plusIsSpace: Boolean): Option[String] =
    if s.indexOf('%') < 0 && !(plusIsSpace && s.indexOf('+') >= 0) then return Some(s)
    val out = new ByteArrayOutputStream(s.length)
    var i = 0
    while i < s.length do
      s.charAt(i) match
        case '%' =>
          if i + 2 >= s.length then return None
          val hi = Character.digit(s.charAt(i + 1), 16)
          val lo = Character.digit(s.charAt(i + 2), 16)
          if hi < 0 || lo < 0 then return None
          out.write(hi * 16 + lo)
          i += 3
        case '+' if plusIsSpace =>
          out.write(' ')
          i += 1
        case _ =>
          // Copy a run of literal characters as UTF-8.
          var j = i + 1
          while j < s.length && s.charAt(j) != '%' && !(plusIsSpace && s.charAt(j) == '+') do j += 1
          out.write(s.substring(i, j).getBytes(UTF_8))
          i = j
    val decoder = UTF_8.newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    try Some(decoder.decode(ByteBuffer.wrap(out.toByteArray)).toString)
    catch case _: CharacterCodingException => None
