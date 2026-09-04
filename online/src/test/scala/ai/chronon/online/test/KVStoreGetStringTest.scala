/*
 *    Copyright (C) 2023 The Chronon Authors.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package ai.chronon.online.test

import ai.chronon.online.KVStore
import ai.chronon.online.KVStore.{GetRequest, GetResponse, PutRequest, TimedValue}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future
import scala.util.Success

class KVStoreGetStringTest extends AnyFlatSpec with Matchers {

  // Backing store that always returns a successful-but-empty result, mimicking BigTable returning no rows
  // for a missing key (values = Success(Seq.empty)), as opposed to a failed lookup.
  private class EmptyResultKVStore extends KVStore {
    override def create(dataset: String): Unit = {}
    override def multiGet(requests: Seq[GetRequest]): Future[Seq[GetResponse]] =
      Future.successful(requests.map(r => GetResponse(r, Success(Seq.empty[TimedValue]))))
    override def multiPut(keyValueDatasets: Seq[PutRequest]): Future[Seq[Boolean]] =
      Future.successful(keyValueDatasets.map(_ => true))
    override def bulkPut(sourceOfflineTable: String, destinationOnlineDataSet: String, partition: String): Unit = {}
  }

  // Regression test for a missing metadata/serving-info key producing a synchronous throw (which escaped to the
  // router as a 500). getString must honor its Try[String] contract and return a Failure instead.
  it should "return a Failure rather than throw when the backing store returns an empty result" in {
    val store = new EmptyResultKVStore

    noException should be thrownBy store.getString("missing_key", "SOME_DATASET", 10000)

    val result = store.getString("missing_key", "SOME_DATASET", 10000)
    result.isFailure shouldBe true
    result.failed.get shouldBe a[java.util.NoSuchElementException]
  }
}
