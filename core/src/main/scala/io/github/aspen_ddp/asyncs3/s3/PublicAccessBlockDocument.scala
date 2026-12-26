package io.github.aspen_ddp.asyncs3.s3

import io.github.aspen_ddp.asyncs3.storage.PublicAccessBlock
import io.github.aspen_ddp.asyncs3.xml.{XmlReader, XmlWriter}

/** The `PublicAccessBlockConfiguration` document of PutPublicAccessBlock and GetPublicAccessBlock. */
private[s3] object PublicAccessBlockDocument:

  /** The largest document accepted, which the caller checks. */
  val MaxBytes: Long = 65536

  private val Root = "PublicAccessBlockConfiguration"
  private val BlockPublicAcls = "BlockPublicAcls"
  private val IgnorePublicAcls = "IgnorePublicAcls"
  private val BlockPublicPolicy = "BlockPublicPolicy"
  private val RestrictPublicBuckets = "RestrictPublicBuckets"
  private val Elements = Set(BlockPublicAcls, IgnorePublicAcls, BlockPublicPolicy, RestrictPublicBuckets)

  /** The settings of a document, one that is left out being false. Text beside the settings is refused: it may be one
    * that was meant.
    */
  def parse(body: Array[Byte]): Either[S3Error, PublicAccessBlock] =
    for
      root <- XmlReader.parse(body)
      names = root.children.map(_.name)
      _ <- Either.cond(root.name == Root && root.text.isBlank && names.forall(Elements) &&
        names.distinct.size == names.size && root.children.forall(c =>
          c.children.isEmpty && Set("true", "false")(c.text.trim)), (), S3Error.MalformedXML())
    yield
      def set(name: String) = root.child(name).exists(_.text.trim == "true")
      PublicAccessBlock(set(BlockPublicAcls), set(IgnorePublicAcls), set(BlockPublicPolicy), set(RestrictPublicBuckets))

  def render(b: PublicAccessBlock): Array[Byte] =
    val w = XmlWriter()
    w.open(Root, "xmlns" -> XmlWriter.S3Namespace)
    w.leaf(BlockPublicAcls, b.blockPublicAcls.toString)
    w.leaf(IgnorePublicAcls, b.ignorePublicAcls.toString)
    w.leaf(BlockPublicPolicy, b.blockPublicPolicy.toString)
    w.leaf(RestrictPublicBuckets, b.restrictPublicBuckets.toString)
    w.close()
    w.toBytes
