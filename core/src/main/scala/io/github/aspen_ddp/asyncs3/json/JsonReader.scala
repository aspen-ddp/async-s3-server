package io.github.aspen_ddp.asyncs3.json

import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, CodingErrorAction}
import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.mutable

/** A JSON value. An object's fields are in the order given, no name twice; a number is its text. */
enum Json:
  case Obj(fields: Vector[(String, Json)])
  case Arr(items: Vector[Json])
  case Str(value: String)
  case Num(text: String)
  case Bool(value: Boolean)
  case Null

/** Reads the small JSON documents S3 requests carry, strictly as RFC 8259 writes them, in UTF-8 without a byte order
  * mark. It also refuses what two readers could take two ways: a name given twice in one object, and half of a
  * surrogate pair.
  */
object JsonReader:
  /** How deep arrays and objects may nest, which bounds the recursion. */
  val MaxDepth = 32

  /** The document's value, or what is wrong with it. */
  def parse(bytes: Array[Byte]): Either[String, Json] =
    try
      val decoder = UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
      Right(Parser(decoder.decode(ByteBuffer.wrap(bytes)).toString).document())
    catch
      case _: CharacterCodingException => Left("The document is not UTF-8")
      case e: Refused => Left(e.getMessage)

  private final class Refused(message: String) extends Exception(message, null, false, false)

  private final class Parser(text: String):
    private var at = 0

    def document(): Json =
      val result = value(0)
      skipSpace()
      if at < text.length then refuse("text after the value")
      result

    private def refuse(what: String): Nothing = refuseJson(s"Not JSON: $what")

    /** Refuses what may well be JSON, but is not taken. */
    private def refuseJson(what: String): Nothing = throw Refused(s"$what, at character $at")

    /** The next character, or NUL at the end, which no token starts with. */
    private def peek: Char = if at < text.length then text.charAt(at) else '\u0000'

    private def skipSpace(): Unit =
      while peek == ' ' || peek == '\t' || peek == '\n' || peek == '\r' do at += 1

    private def take(c: Char): Boolean =
      val found = peek == c
      if found then at += 1
      found

    private def expect(c: Char): Unit =
      if !take(c) then refuse(s"'$c' expected")

    /** The value at the next token; `depth` is the number of arrays and objects around it. */
    private def value(depth: Int): Json =
      skipSpace()
      peek match
        case '{' => obj(depth + 1)
        case '[' => array(depth + 1)
        case '"' => Json.Str(string())
        case 't' => word("true", Json.Bool(true))
        case 'f' => word("false", Json.Bool(false))
        case 'n' => word("null", Json.Null)
        case c if c == '-' || isDigit(c) => number()
        case _ => refuse("a value expected")

    private def word(expected: String, result: Json): Json =
      if !text.startsWith(expected, at) then refuse("a value expected")
      at += expected.length
      result

    private def obj(depth: Int): Json =
      enter(depth)
      val fields = Vector.newBuilder[(String, Json)]
      val names = mutable.HashSet.empty[String]
      skipSpace()
      if !take('}') then
        var more = true
        while more do
          skipSpace()
          if peek != '"' then refuse("a name expected")
          val name = string()
          if !names.add(name) then refuseJson(s"The name \"$name\" is given twice in one object")
          skipSpace()
          expect(':')
          fields += name -> value(depth)
          skipSpace()
          more = take(',')
          if !more then expect('}')
      Json.Obj(fields.result())

    private def array(depth: Int): Json =
      enter(depth)
      val items = Vector.newBuilder[Json]
      skipSpace()
      if !take(']') then
        var more = true
        while more do
          items += value(depth)
          skipSpace()
          more = take(',')
          if !more then expect(']')
      Json.Arr(items.result())

    /** Past the bracket that opens an array or object at `depth`. */
    private def enter(depth: Int): Unit =
      if depth > MaxDepth then refuseJson(s"Arrays and objects nest more than $MaxDepth deep")
      at += 1

    private def number(): Json =
      val start = at
      take('-')
      if !take('0') then digits()
      if take('.') then digits()
      if take('e') || take('E') then
        if !take('+') then take('-')
        digits()
      Json.Num(text.substring(start, at))

    private def digits(): Unit =
      if !isDigit(peek) then refuse("a digit expected")
      while isDigit(peek) do at += 1

    private def isDigit(c: Char): Boolean = c >= '0' && c <= '9'

    private def string(): String =
      expect('"')
      val result = new java.lang.StringBuilder
      while !take('"') do
        if at >= text.length then refuse("a string that does not end")
        val c = text.charAt(at)
        if c < ' ' then refuse("a control character in a string")
        at += 1
        if c == '\\' then escape(result) else result.append(c)
      result.toString

    /** What follows a backslash. A surrogate is taken only as one of a pair. */
    private def escape(result: java.lang.StringBuilder): Unit =
      val c = peek
      at += 1
      c match
        case '"' | '\\' | '/' => result.append(c)
        case 'b' => result.append('\b')
        case 'f' => result.append('\f')
        case 'n' => result.append('\n')
        case 'r' => result.append('\r')
        case 't' => result.append('\t')
        case 'u' =>
          val unit = hex4()
          if Character.isHighSurrogate(unit) then
            if !(take('\\') && take('u')) then refuse("half of a surrogate pair")
            val low = hex4()
            if !Character.isLowSurrogate(low) then refuse("half of a surrogate pair")
            result.append(unit).append(low)
          else if Character.isLowSurrogate(unit) then refuse("half of a surrogate pair")
          else result.append(unit)
        case _ => refuse("an unknown escape")

    private def hex4(): Char =
      var code = 0
      for _ <- 1 to 4 do
        val c = peek
        val digit =
          if isDigit(c) then c - '0'
          else if c >= 'a' && c <= 'f' then c - 'a' + 10
          else if c >= 'A' && c <= 'F' then c - 'A' + 10
          else refuse("four hexadecimal digits expected")
        code = code * 16 + digit
        at += 1
      code.toChar
