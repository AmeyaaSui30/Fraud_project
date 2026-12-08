package somsat

import java.util.Properties
import org.apache.kafka.clients.admin.{Admin, AdminClientConfig, NewTopic}
import scala.jdk.CollectionConverters._

/** Creates the app's topics if they do not exist. Partition count is fixed here so it
  * does not depend on the broker's auto-create default.
  */
object Topics {
  def ensure(cfg: AppConfig): Unit = {
    val props = new Properties()
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.bootstrap)
    val admin = Admin.create(props)
    try {
      val existing = admin.listTopics().names().get().asScala
      val wanted = List(cfg.rawTopic, cfg.dlqTopic, cfg.decisionsTopic).filterNot(existing.contains)
      if (wanted.nonEmpty)
        admin.createTopics(wanted.map(t => new NewTopic(t, cfg.partitions, 1.toShort)).asJava).all().get()
    } finally admin.close()
  }
}
