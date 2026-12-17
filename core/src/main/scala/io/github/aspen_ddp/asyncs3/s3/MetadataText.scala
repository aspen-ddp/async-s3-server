package io.github.aspen_ddp.asyncs3.s3

import java.nio.ByteBuffer
import java.nio.charset.{Charset, CodingErrorAction}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.util.Base64
import scala.util.Try
import scala.util.matching.Regex

/** User metadata values between the wire and storage, as S3 documents: "Values of such headers are character decoded
  * as per RFC 2047 before storing and encoded as per RFC 2047 to make them mail-safe before returning. If the string
  * contains only US-ASCII characters, it is presented as is."
  *
  * A header value arrives with one char per octet. Non-ASCII octets that are valid UTF-8 are read as UTF-8 (what SDKs
  * send), any others as ISO-8859-1.
  */
object MetadataText:

  private val EncodedWord: Regex = """=\?([^?\s]+)\?([BbQq])\?([^?\s]*)\?=""".r
  private val BetweenWords: Regex = """(\?=)\s+(=\?)""".r

  /** The text a received header value stands for. */
  def decode(value: String): String =
    val text = fromOctets(value)
    if !text.contains("=?") then text
    else
      // Whitespace between two adjacent encoded-words is not part of the text (RFC 2047 section 6.2).
      val joined = BetweenWords.replaceAllIn(text, "$1$2")
      val decoded = EncodedWord.replaceAllIn(joined, m => Regex.quoteReplacement(word(m).getOrElse(m.matched)))
      if decoded == joined then text else decoded

  /** The header value that carries stored text: the text itself when it is ASCII, else one RFC 2047 encoded-word. */
  def encode(text: String): String =
    if text.forall(_ < 0x80) then text
    else "=?UTF-8?B?" + Base64.getEncoder.encodeToString(text.getBytes(UTF_8)) + "?="

  private def fromOctets(value: String): String =
    if value.forall(_ < 0x80) || value.exists(_ > 0xFF) then value
    else
      val bytes = value.getBytes(ISO_8859_1)
      Try(UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes)).toString).getOrElse(value)

  private def word(m: Regex.Match): Option[String] =
    for
      charset <- Try(Charset.forName(m.group(1))).toOption
      bytes <- m.group(2).toUpperCase match
        case "B" => Try(Base64.getDecoder.decode(m.group(3))).toOption
        case _ => quoted(m.group(3))
      text <- Try(charset.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes)).toString).toOption
    yield text

  /** RFC 2047 "Q" encoding: `_` is a space, `=XX` a byte, anything else itself. */
  private def quoted(s: String): Option[Array[Byte]] =
    val out = java.io.ByteArrayOutputStream()
    var i = 0
    var ok = true
    while ok && i < s.length do
      s.charAt(i) match
        case '_' => out.write(' '); i += 1
        case '=' if i + 2 < s.length && hex(s.charAt(i + 1)) >= 0 && hex(s.charAt(i + 2)) >= 0 =>
          out.write(hex(s.charAt(i + 1)) * 16 + hex(s.charAt(i + 2)))
          i += 3
        case '=' => ok = false
        case c if c < 0x80 => out.write(c); i += 1
        case _ => ok = false
    if ok then Some(out.toByteArray) else None

  private def hex(c: Char): Int = if c < 0x80 then Character.digit(c, 16) else -1
