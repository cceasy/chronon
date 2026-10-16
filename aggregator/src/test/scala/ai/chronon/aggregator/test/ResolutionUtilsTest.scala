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

package ai.chronon.aggregator.test

import ai.chronon.aggregator.windowing.ResolutionUtils
import ai.chronon.api.Extensions.WindowOps
import ai.chronon.api.{Builders, Operation, TimeUnit, TsUtils, Window}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ResolutionUtilsTest extends AnyFlatSpec with Matchers {

  private val queryTs = TsUtils.round(1760000000000L, 60 * 1000L) + 37 * 1000L // deliberately off-hop

  private def groupByOf(aggs: ai.chronon.api.Aggregation*) =
    Builders.GroupBy(aggregations = aggs, keyColumns = Seq("merchantId"))

  "smallestWindowStartMillis" should "bound the scan at the longest window's hop-aligned tail" in {
    // mirrors risk_pa_pre_card_online_ct/ts_mid: all sub-hour windows, 1-min tail hop
    val gb = groupByOf(
      Builders.Aggregation(Operation.COUNT,
                           "attemptId",
                           Seq(new Window(5, TimeUnit.MINUTES), new Window(30, TimeUnit.MINUTES))),
      Builders.Aggregation(Operation.LAST_K, "attemptRawInfo", Seq(new Window(30, TimeUnit.MINUTES)))
    )

    val start = ResolutionUtils.smallestWindowStartMillis(gb, queryTs)
    start shouldBe defined
    // 30m window, 1-min hop
    start.get shouldBe TsUtils.round(queryTs - new Window(30, TimeUnit.MINUTES).millis, 60 * 1000L)
    // never admits less than the window itself
    start.get should be <= (queryTs - new Window(30, TimeUnit.MINUTES).millis)
  }

  it should "use each window's own hop size rather than the smallest hop" in {
    // 2h window takes a 5-min hop even though the 30m sibling forces a 1-min smallestTailHop
    val gb = groupByOf(
      Builders.Aggregation(Operation.COUNT, "attemptId", Seq(new Window(30, TimeUnit.MINUTES))),
      Builders.Aggregation(Operation.SUM, "amountUsd", Seq(new Window(2, TimeUnit.HOURS)))
    )

    val start = ResolutionUtils.smallestWindowStartMillis(gb, queryTs)
    start.get shouldBe TsUtils.round(queryTs - new Window(2, TimeUnit.HOURS).millis, 5 * 60 * 1000L)
  }

  it should "return None when any aggregation is unwindowed" in {
    // unwindowed aggs merge every tile regardless of ts, so no lower bound is safe
    val gb = groupByOf(
      Builders.Aggregation(Operation.COUNT, "attemptId", Seq(new Window(30, TimeUnit.MINUTES))),
      Builders.Aggregation(Operation.SUM, "amountUsd", null)
    )

    ResolutionUtils.smallestWindowStartMillis(gb, queryTs) shouldBe None
  }

  it should "return None when there are no aggregations" in {
    ResolutionUtils.smallestWindowStartMillis(Builders.GroupBy(keyColumns = Seq("merchantId")), queryTs) shouldBe None
  }

  it should "land on the streaming tile grid without extra rounding" in {
    // guards the no-extra-rounding assumption in GroupByFetcher: breaks if a hop size stops nesting
    val windowSets = Seq(
      Seq(new Window(5, TimeUnit.MINUTES), new Window(30, TimeUnit.MINUTES)),
      Seq(new Window(30, TimeUnit.MINUTES), new Window(2, TimeUnit.HOURS)),
      Seq(new Window(2, TimeUnit.HOURS), new Window(1, TimeUnit.DAYS)),
      Seq(new Window(6, TimeUnit.HOURS), new Window(30, TimeUnit.DAYS))
    )

    windowSets.foreach { windows =>
      val gb = groupByOf(windows.map(w => Builders.Aggregation(Operation.COUNT, "attemptId", Seq(w))): _*)
      val tileSize = ResolutionUtils.getSmallestTailHopMillis(gb)
      val start = ResolutionUtils.smallestWindowStartMillis(gb, queryTs).get
      withClue(s"windows $windows, tile $tileSize: ") {
        start % tileSize shouldBe 0L
      }
    }
  }

  it should "never exclude a tile the aggregator would still merge" in {
    // the bound must sit at or below every per-window admission cutoff in updateIrTiled
    val windows = Seq(new Window(5, TimeUnit.MINUTES),
                      new Window(30, TimeUnit.MINUTES),
                      new Window(6, TimeUnit.HOURS),
                      new Window(7, TimeUnit.DAYS))
    val gb = groupByOf(windows.map(w => Builders.Aggregation(Operation.COUNT, "attemptId", Seq(w))): _*)

    val start = ResolutionUtils.smallestWindowStartMillis(gb, queryTs).get
    windows.foreach { w =>
      val aggCutoff = TsUtils.round(queryTs - w.millis, ai.chronon.aggregator.windowing.DefaultResolution.calculateTailHop(w))
      withClue(s"window $w: ") { start should be <= aggCutoff }
    }
  }
}
