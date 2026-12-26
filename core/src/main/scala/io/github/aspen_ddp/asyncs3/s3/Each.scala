package io.github.aspen_ddp.asyncs3.s3

/** Every result of `f`, or its first failure. */
private[s3] def each[A, B](values: Vector[A])(f: A => Either[S3Error, B]): Either[S3Error, Vector[B]] =
  values.foldLeft[Either[S3Error, Vector[B]]](Right(Vector.empty)): (done, value) =>
    done.flatMap(results => f(value).map(results :+ _))
