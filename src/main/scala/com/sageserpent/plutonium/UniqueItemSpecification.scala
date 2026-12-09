package com.sageserpent.plutonium

import scala.reflect.{ClassTag, classTag}

object UniqueItemSpecification {
  def forItem[Item: ClassTag](id: Any): UniqueItemSpecification =
    UniqueItemSpecification(id, classTag[Item].runtimeClass)
}

case class UniqueItemSpecification(id: Any, clazz: Class[_])
