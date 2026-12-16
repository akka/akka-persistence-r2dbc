/*
 * Copyright (C) 2022 - 2025 Lightbend Inc. <https://akka.io>
 */

package akka.persistence.r2dbc

import scala.concurrent.Await
import scala.concurrent.duration._

import akka.Done
import akka.actor.testkit.typed.scaladsl.LogCapturing
import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorSystem
import akka.persistence.query.NoOffset
import akka.persistence.query.PersistenceQuery
import akka.persistence.query.UpdatedDurableState
import akka.persistence.r2dbc.TestActors.Persister
import akka.persistence.r2dbc.cleanup.scaladsl.EventSourcedCleanup
import akka.persistence.r2dbc.internal.SqlIdentifiers
import akka.persistence.r2dbc.query.scaladsl.R2dbcReadJournal
import akka.persistence.r2dbc.state.scaladsl.R2dbcDurableStateStore
import akka.persistence.state.DurableStateStoreRegistry
import akka.persistence.state.scaladsl.GetObjectResult
import akka.persistence.typed.PersistenceId
import akka.stream.scaladsl.Sink
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory
import io.r2dbc.h2.H2ConnectionConfiguration
import io.r2dbc.h2.H2ConnectionFactory
import io.r2dbc.h2.H2ConnectionOption
import org.scalatest.wordspec.AnyWordSpecLike
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

object QuotedNamesSpec {
  // all of these names are only valid, or only keep their case, when quoted
  val Schema = "Akka Quoted-Schema"
  val JournalTable = "Event-Journal"
  val SnapshotTable = "Snapshot Table"
  val StateTable = "Durable State"
  val CustomJournalTable = "select"
  val CustomStateTable = "order"

  val CustomJournalEntity = "QuotedCustomJournalEntity"
  val CustomStateEntity = "QuotedCustomStateEntity"

  private val H2Database = "quoted-names-db"

  val config: Config = ConfigFactory
    .parseString(s"""
    akka.persistence.r2dbc {
      schema = "$Schema"
      journal.table = "$JournalTable"
      journal.custom-table.$CustomJournalEntity = "$CustomJournalTable"
      snapshot.table = "$SnapshotTable"
      state.table = "$StateTable"
      state.custom-table.$CustomStateEntity = "$CustomStateTable"
    }
    """)
    .withFallback(
      if (TestConfig.config.getString("akka.persistence.r2dbc.connection-factory.dialect") == "h2")
        // H2 creates the tables, in a separate in memory database
        ConfigFactory.parseString(s"""
          akka.persistence.r2dbc.connection-factory {
            protocol = "mem"
            database = "$H2Database"
            schema = "$Schema"
            journal-table = "$JournalTable"
            snapshot-table = "$SnapshotTable"
            state-table = "$StateTable"
          }
          """)
      else ConfigFactory.empty())
    .withFallback(TestConfig.config)

  // H2 doesn't create the schema, it must exist before the tables are created on first connection
  private def createH2Schema(): Unit = {
    val connectionFactory = new H2ConnectionFactory(
      H2ConnectionConfiguration
        .builder()
        .inMemory(H2Database)
        .property(H2ConnectionOption.DB_CLOSE_DELAY, "-1")
        .build())
    val connection = Mono.from(connectionFactory.create()).block()
    val statement = connection.createStatement(s"create schema if not exists ${SqlIdentifiers.quote(Schema)}")
    Flux.from(statement.execute()).flatMap(_.getRowsUpdated).blockLast()
    Mono.from(connection.close()).block()
  }
}

class QuotedNamesSpec
    extends ScalaTestWithActorTestKit(QuotedNamesSpec.config)
    with AnyWordSpecLike
    with TestDbLifecycle
    with TestData
    with LogCapturing {
  import QuotedNamesSpec._

  override def typedSystem: ActorSystem[_] = system

  private lazy val query =
    PersistenceQuery(testKit.system).readJournalFor[R2dbcReadJournal](R2dbcReadJournal.Identifier)
  private lazy val store = DurableStateStoreRegistry(testKit.system)
    .durableStateStoreFor[R2dbcDurableStateStore[String]](R2dbcDurableStateStore.Identifier)

  private def ddl(slice: Int, statement: String): Unit =
    Await.result(r2dbcExecutor(slice).executeDdl("beforeAll ddl")(_.createStatement(statement)), 20.seconds)

  private def copyTable(slice: Int, from: String, to: String, primaryKey: String): Unit = {
    ddl(slice, s"drop table if exists $to")
    ddl(slice, s"create table $to as select * from $from where persistence_id = ''")
    ddl(slice, s"alter table $to alter column slice set not null")
    ddl(slice, s"alter table $to alter column persistence_id set not null")
    if (primaryKey.contains("seq_nr"))
      ddl(slice, s"alter table $to alter column seq_nr set not null")
    ddl(slice, s"alter table $to add primary key ($primaryKey)")
  }

  override def beforeAll(): Unit = {
    val defaultSettings = R2dbcSettings(TestConfig.config.getConfig("akka.persistence.r2dbc"))
    if (settings.dialectName == "h2")
      createH2Schema()

    // the tables must be created before super.beforeAll(), which deletes from all of them
    settings.dataPartitionSliceRanges.foreach { sliceRange =>
      val slice = sliceRange.min
      val journal = settings.journalTableWithSchema(slice)
      val snapshot = settings.snapshotTableWithSchema(slice)
      val state = settings.durableStateTableWithSchema(slice)

      if (settings.dialectName != "h2") {
        ddl(slice, s"create schema if not exists ${SqlIdentifiers.quote(Schema)}")
        copyTable(slice, defaultSettings.journalTableWithSchema(slice), journal, "persistence_id, seq_nr")
        ddl(slice, s"alter table $journal alter column deleted set default false")
        copyTable(slice, defaultSettings.snapshotTableWithSchema(slice), snapshot, "persistence_id")
        copyTable(slice, defaultSettings.durableStateTableWithSchema(slice), state, "persistence_id")
      }

      val customJournal = settings.getJournalTableWithSchema(CustomJournalEntity, slice)
      copyTable(slice, journal, customJournal, "persistence_id, seq_nr")
      ddl(slice, s"alter table $customJournal alter column deleted set default false")
      copyTable(slice, state, settings.getDurableStateTableWithSchema(CustomStateEntity, slice), "persistence_id")
    }
    super.beforeAll()
  }

  private def count(table: String, slice: Int, persistenceId: String): Long =
    r2dbcExecutor(slice)
      .selectOne[Long]("count")(
        _.createStatement(s"select count(*) from $table where persistence_id = '$persistenceId'"),
        row => row.get(0, classOf[java.lang.Long]).longValue())
      .futureValue
      .getOrElse(0L)

  "Schema and table names that must be quoted" should {

    for ((description, newEntityType) <- Seq[(String, () => String)](
        "default" -> (() => nextEntityType()),
        "custom" -> (() => CustomJournalEntity))) {

      s"work for events and snapshots with the $description journal table" in {
        val entityType = newEntityType()
        val persistenceId = PersistenceId.ofUniqueId(nextPid(entityType))
        val pid = persistenceId.id
        val slice = persistenceExt.sliceForPersistenceId(pid)
        val snapshotProbe = createTestProbe[Long]()
        val ack = createTestProbe[Done]()

        val ref = spawn(Persister.withSnapshotAck(persistenceId, Set.empty, snapshotProbe.ref))
        ref ! Persister.PersistWithAck("e1", ack.ref)
        ack.receiveMessage(10.seconds)
        ref ! Persister.PersistWithAck("e2-snap", ack.ref)
        ack.receiveMessage(10.seconds)
        snapshotProbe.receiveMessage(10.seconds) shouldBe 2L
        // update of the existing snapshot
        ref ! Persister.PersistWithAck("e3-snap", ack.ref)
        ack.receiveMessage(10.seconds)
        snapshotProbe.receiveMessage(10.seconds) shouldBe 3L
        ref ! Persister.Stop(ack.ref)
        ack.receiveMessage(10.seconds)

        count(settings.getJournalTableWithSchema(entityType, slice), slice, pid) shouldBe 3L
        count(settings.snapshotTableWithSchema(slice), slice, pid) shouldBe 1L

        val state = createTestProbe[String]()
        spawn(Persister(persistenceId)) ! Persister.GetState(state.ref)
        state.receiveMessage(10.seconds) shouldBe "e1|e2-snap|e3-snap"

        query
          .currentEventsByPersistenceId(pid, 0, Long.MaxValue)
          .runWith(Sink.seq)
          .futureValue
          .map(_.event) shouldBe Seq("e1", "e2-snap", "e3-snap")
        query
          .currentEventsBySlices[String](entityType, slice, slice, NoOffset)
          .runWith(Sink.seq)
          .futureValue
          .filter(_.persistenceId == pid)
          .map(_.event) shouldBe Seq("e1", "e2-snap", "e3-snap")
        query.timestampOf(pid, 1L).futureValue should not be empty
        query.latestEventTimestamp(entityType, slice, slice).futureValue should not be empty
        query.loadEnvelope[String](pid, 1L).futureValue.event shouldBe "e1"
        query.currentPersistenceIds(entityType, None, 1000).runWith(Sink.seq).futureValue should contain(pid)
        query.currentPersistenceIds().runWith(Sink.seq).futureValue should contain(pid)

        new EventSourcedCleanup(system).deleteAll(pid, resetSequenceNumber = true).futureValue
        count(settings.getJournalTableWithSchema(entityType, slice), slice, pid) shouldBe 0L
        count(settings.snapshotTableWithSchema(slice), slice, pid) shouldBe 0L
      }
    }

    for ((description, newEntityType) <- Seq[(String, () => String)](
        "default" -> (() => nextEntityType()),
        "custom" -> (() => CustomStateEntity))) {

      s"work for durable state with the $description table" in {
        val entityType = newEntityType()
        val pid = nextPid(entityType)
        val slice = persistenceExt.sliceForPersistenceId(pid)
        val table = settings.getDurableStateTableWithSchema(entityType, slice)

        store.upsertObject(pid, 1L, "s1", "").futureValue
        store.upsertObject(pid, 2L, "s2", "").futureValue
        store.getObject(pid).futureValue shouldBe GetObjectResult(Some("s2"), 2L)
        count(table, slice, pid) shouldBe 1L

        store
          .currentChangesBySlices(entityType, slice, slice, NoOffset)
          .runWith(Sink.seq)
          .futureValue
          .collect { case change: UpdatedDurableState[String] @unchecked => change.persistenceId } should contain(pid)
        store.currentPersistenceIds(entityType, None, 1000).runWith(Sink.seq).futureValue should contain(pid)
        store.currentPersistenceIds().runWith(Sink.seq).futureValue should contain(pid)

        store.deleteObject(pid, 3L).futureValue
        store.getObject(pid).futureValue.value shouldBe None
        store.deleteObject(pid).futureValue
        count(table, slice, pid) shouldBe 0L
      }
    }
  }
}
