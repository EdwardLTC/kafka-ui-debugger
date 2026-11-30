package dev.edward.kafkadebugger.ui

import com.intellij.icons.AllIcons
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.project.Project
import com.intellij.ui.JBColor
import com.intellij.ui.JBSplitter
import com.intellij.ui.SimpleTextAttributes
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.components.JBTabbedPane
import com.intellij.ui.components.JBTextField
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.JBUI
import dev.edward.kafkadebugger.kafka.KafkaClientService
import dev.edward.kafkadebugger.model.ClusterConfig
import dev.edward.kafkadebugger.model.ConsumerGroupInfo
import dev.edward.kafkadebugger.model.TopicInfo
import java.awt.BorderLayout
import java.awt.Component
import java.awt.Font
import java.awt.FlowLayout
import javax.swing.JButton
import javax.swing.JPanel
import javax.swing.JProgressBar
import javax.swing.JTable
import javax.swing.ListSelectionModel
import javax.swing.SwingConstants
import javax.swing.SwingUtilities
import javax.swing.event.DocumentEvent
import javax.swing.event.DocumentListener
import javax.swing.table.DefaultTableModel
import javax.swing.table.TableCellRenderer

private fun readOnlyModel(vararg columns: String, types: List<Class<*>>? = null): DefaultTableModel = object : DefaultTableModel(arrayOf(*columns), 0) {
    override fun isCellEditable(row: Int, column: Int) = false
    override fun getColumnClass(columnIndex: Int): Class<*> = types?.getOrNull(columnIndex) ?: String::class.java
}

private val LONG: Class<*> = Long::class.javaObjectType
private val INT: Class<*> = Int::class.javaObjectType

/** Horizontal bar showing a partition's share of the topic's messages (spot skewed keys at a glance). */
private class ShareBarRenderer : TableCellRenderer {
    private val bar = JProgressBar(0, 100).apply {
        isStringPainted = true
        border = JBUI.Borders.empty(3, 4)
    }

    override fun getTableCellRendererComponent(
        table: JTable, value: Any?, isSelected: Boolean, hasFocus: Boolean, row: Int, column: Int
    ): Component {
        val pct = (value as? Number)?.toInt() ?: 0
        bar.value = pct
        bar.string = "$pct%"
        return bar
    }
}

class TopicInspectorPanel(
    private val onConsume: (topic: String) -> Unit = {},
    private val onProduce: (topic: String) -> Unit = {}
) : JPanel(BorderLayout()) {

    private var loadedTopic: String? = null
    private var allConfigs: List<Pair<String, String>> = emptyList()

    private val titleLabel = JBLabel("No topic selected").apply {
        font = font.deriveFont(Font.BOLD, font.size2D + 2f)
    }
    private val chipsPanel = JPanel(WrapLayout(FlowLayout.LEFT, JBUI.scale(16), JBUI.scale(2))).apply { isOpaque = false }
    private val consumeLink = UiKit.link("Consume messages") { loadedTopic?.let(onConsume) }
    private val produceLink = UiKit.link("Produce to topic") { loadedTopic?.let(onProduce) }

    private val partitionsModel = readOnlyModel(
        "Partition", "Leader", "Replicas", "ISR", "Begin offset", "End offset", "Messages", "Share", "Health",
        types = listOf(INT, INT, String::class.java, String::class.java, LONG, LONG, LONG, INT, String::class.java)
    )
    private val partitionsTable = JBTable(partitionsModel).apply {
        autoCreateRowSorter = true
        rowHeight = JBUI.scale(24)
        emptyText.text = "Select a topic in the explorer"
        columnModel.getColumn(0).cellRenderer = CellRenderer(SwingConstants.LEFT) { v -> v.toString() to SimpleTextAttributes.REGULAR_ATTRIBUTES }
        columnModel.getColumn(1).cellRenderer = CellRenderer { v ->
            val id = (v as? Number)?.toInt() ?: -1
            (if (id < 0) "none" else "broker $id") to (if (id < 0) UiKit.ERROR_ATTRS else SimpleTextAttributes.REGULAR_ATTRIBUTES)
        }
        columnModel.getColumn(4).cellRenderer = CellRenderer.grayNumber()
        columnModel.getColumn(5).cellRenderer = CellRenderer.grayNumber()
        columnModel.getColumn(6).cellRenderer = CellRenderer.number()
        columnModel.getColumn(7).apply {
            cellRenderer = ShareBarRenderer()
            preferredWidth = JBUI.scale(110)
        }
        columnModel.getColumn(8).cellRenderer = CellRenderer { v ->
            val s = v?.toString().orEmpty()
            s to (if (s == "In sync") UiKit.OK_ATTRS else UiKit.ERROR_ATTRS)
        }
    }

    private val configFilter = JBTextField(20).apply { emptyText.text = "Filter configs..." }
    private val configsModel = readOnlyModel("Config", "Value")
    private val configsTable = JBTable(configsModel).apply {
        autoCreateRowSorter = true
        rowHeight = JBUI.scale(22)
        emptyText.text = "All configs use broker defaults"
    }

    init {
        val summary = JPanel(BorderLayout()).apply {
            border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(6, 8))
            add(titleLabel, BorderLayout.NORTH)
            add(chipsPanel, BorderLayout.CENTER)
            add(JPanel(WrapLayout(FlowLayout.LEFT, JBUI.scale(14), JBUI.scale(2))).apply {
                isOpaque = false
                add(consumeLink)
                add(produceLink)
            }, BorderLayout.SOUTH)
        }
        setLinksEnabled(false)

        val partitionsPanel = JPanel(BorderLayout()).apply {
            add(UiKit.sectionTitle("Partitions"), BorderLayout.NORTH)
            add(JBScrollPane(partitionsTable).apply { border = UiKit.topBorder() }, BorderLayout.CENTER)
        }
        val configsPanel = JPanel(BorderLayout()).apply {
            add(JPanel(BorderLayout()).apply {
                add(UiKit.sectionTitle("Non-default configs"), BorderLayout.WEST)
                add(JPanel(FlowLayout(FlowLayout.RIGHT, JBUI.scale(6), JBUI.scale(2))).apply { add(configFilter) }, BorderLayout.EAST)
            }, BorderLayout.NORTH)
            add(JBScrollPane(configsTable).apply { border = UiKit.topBorder() }, BorderLayout.CENTER)
        }

        add(summary, BorderLayout.NORTH)
        add(JBSplitter(true, 0.55f).apply {
            setHonorComponentsMinimumSize(false)
            firstComponent = partitionsPanel
            secondComponent = configsPanel
        }, BorderLayout.CENTER)

        configFilter.document.addDocumentListener(object : DocumentListener {
            override fun insertUpdate(e: DocumentEvent?) = applyConfigFilter()
            override fun removeUpdate(e: DocumentEvent?) = applyConfigFilter()
            override fun changedUpdate(e: DocumentEvent?) = applyConfigFilter()
        })
    }

    private fun setLinksEnabled(enabled: Boolean) {
        consumeLink.isEnabled = enabled
        produceLink.isEnabled = enabled
    }

    private fun applyConfigFilter() {
        val q = configFilter.text.trim().lowercase()
        configsModel.rowCount = 0
        allConfigs.filter { q.isEmpty() || it.first.lowercase().contains(q) || it.second.lowercase().contains(q) }
            .forEach { (k, v) -> configsModel.addRow(arrayOf(k, v)) }
    }

    private fun setChips(vararg chips: Component) {
        chipsPanel.removeAll()
        chips.forEach { chipsPanel.add(it) }
        chipsPanel.revalidate()
        chipsPanel.repaint()
    }

    fun loadTopic(cluster: ClusterConfig, topicName: String) {
        titleLabel.text = topicName
        setChips(UiKit.chip("", "Loading...", SimpleTextAttributes.GRAYED_ATTRIBUTES))
        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                val detail: TopicInfo = KafkaClientService.getTopicDetail(cluster, topicName)
                SwingUtilities.invokeLater {
                    loadedTopic = detail.name
                    setLinksEnabled(true)
                    titleLabel.text = detail.name
                    val underReplicated = detail.partitions.count { it.isrIds.size < it.replicaIds.size }
                    setChips(
                        UiKit.chip("Partitions", detail.partitionCount.toString()),
                        UiKit.chip("Replication factor", detail.replicationFactor.toString()),
                        UiKit.chip("Messages", UiKit.formatCount(detail.totalMessages)),
                        UiKit.chip("Internal", if (detail.internal) "yes" else "no"),
                        if (underReplicated == 0) UiKit.chip("Health", "all partitions in sync", UiKit.OK_ATTRS)
                        else UiKit.chip("Health", "$underReplicated under-replicated", UiKit.ERROR_ATTRS)
                    )

                    val total = detail.totalMessages.coerceAtLeast(1L)
                    partitionsModel.rowCount = 0
                    detail.partitions.forEach { p ->
                        val health = when {
                            p.leaderId < 0 -> "No leader"
                            p.isrIds.size < p.replicaIds.size -> "Under-replicated"
                            else -> "In sync"
                        }
                        partitionsModel.addRow(
                            arrayOf<Any?>(
                                p.partition,
                                p.leaderId,
                                p.replicaIds.joinToString(", "),
                                p.isrIds.joinToString(", "),
                                p.beginningOffset,
                                p.endOffset,
                                p.messageCount,
                                ((p.messageCount * 100) / total).toInt(),
                                health
                            )
                        )
                    }
                    allConfigs = detail.configs.map { (k, v) -> k to v }
                    applyConfigFilter()
                }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    loadedTopic = null
                    setLinksEnabled(false)
                    setChips(UiKit.chip("Failed to load:", e.cause?.message ?: e.message ?: "unknown error", UiKit.ERROR_ATTRS))
                }
            }
        }
    }
}

class ConsumerGroupsPanel(private val project: Project) : JPanel(BorderLayout()) {

    private var currentCluster: ClusterConfig? = null
    private var groups: List<ConsumerGroupInfo> = emptyList()
    private var visibleGroups: List<ConsumerGroupInfo> = emptyList()

    private val statusLabel = JBLabel("Click Refresh to load consumer groups.").apply { foreground = JBColor.GRAY }
    private val refreshBtn = JButton("Refresh", AllIcons.Actions.Refresh)
    private val resetOffsetsBtn = JButton("Reset offsets...")
    private val filterField = JBTextField(20).apply { emptyText.text = "Filter groups..." }
    private val summaryPanel = JPanel(WrapLayout(FlowLayout.LEFT, JBUI.scale(16), JBUI.scale(2))).apply { isOpaque = false }

    private val groupsModel = readOnlyModel(
        "Group ID", "State", "Coordinator", "Members", "Total lag",
        types = listOf(String::class.java, String::class.java, String::class.java, INT, LONG)
    )
    private val groupsTable = JBTable(groupsModel).apply {
        setSelectionMode(ListSelectionModel.SINGLE_SELECTION)
        autoCreateRowSorter = true
        rowHeight = JBUI.scale(24)
        emptyText.text = "No consumer groups"
        columnModel.getColumn(0).preferredWidth = JBUI.scale(260)
        columnModel.getColumn(1).cellRenderer = CellRenderer { v ->
            val s = v?.toString().orEmpty()
            s to stateAttrs(s)
        }
        columnModel.getColumn(3).cellRenderer = CellRenderer.number()
        columnModel.getColumn(4).cellRenderer = CellRenderer.lag()
    }

    private val offsetsModel = readOnlyModel(
        "Topic", "Partition", "Committed offset", "Log end offset", "Lag",
        types = listOf(String::class.java, INT, LONG, LONG, LONG)
    )
    private val offsetsTable = JBTable(offsetsModel).apply {
        autoCreateRowSorter = true
        rowHeight = JBUI.scale(22)
        emptyText.text = "Select a group"
        columnModel.getColumn(2).cellRenderer = CellRenderer.grayNumber()
        columnModel.getColumn(3).cellRenderer = CellRenderer.grayNumber()
        columnModel.getColumn(4).cellRenderer = CellRenderer.lag()
    }

    private val membersModel = readOnlyModel("Client ID", "Host", "Assigned partitions")
    private val membersTable = JBTable(membersModel).apply {
        rowHeight = JBUI.scale(22)
        emptyText.text = "No active members"
    }

    init {
        val toolbar = JPanel(WrapLayout(FlowLayout.LEFT, JBUI.scale(8), JBUI.scale(4))).apply {
            border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(2, 4))
            add(refreshBtn)
            add(resetOffsetsBtn)
            add(filterField)
            add(statusLabel)
        }
        add(toolbar, BorderLayout.NORTH)

        val detailTabs = JBTabbedPane().apply {
            addTab("Partition offsets & lag", JBScrollPane(offsetsTable))
            addTab("Active members", JBScrollPane(membersTable))
        }
        val detailPanel = JPanel(BorderLayout()).apply {
            add(JPanel(BorderLayout()).apply {
                border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(4, 8))
                add(summaryPanel, BorderLayout.CENTER)
            }, BorderLayout.NORTH)
            add(detailTabs, BorderLayout.CENTER)
        }

        add(JBSplitter(true, 0.42f).apply {
            setHonorComponentsMinimumSize(false)
            firstComponent = JBScrollPane(groupsTable)
            secondComponent = detailPanel
        }, BorderLayout.CENTER)

        showNoSelection()
        resetOffsetsBtn.isEnabled = false

        refreshBtn.addActionListener { refresh() }
        resetOffsetsBtn.addActionListener { promptResetOffsets() }
        filterField.document.addDocumentListener(object : DocumentListener {
            override fun insertUpdate(e: DocumentEvent?) = applyFilter()
            override fun removeUpdate(e: DocumentEvent?) = applyFilter()
            override fun changedUpdate(e: DocumentEvent?) = applyFilter()
        })
        groupsTable.selectionModel.addListSelectionListener { e ->
            if (e.valueIsAdjusting) return@addListSelectionListener
            val group = selectedGroup()
            if (group != null) showGroupDetail(group) else showNoSelection()
        }
    }

    private fun stateAttrs(state: String): SimpleTextAttributes {
        val s = state.lowercase()
        return when {
            s.contains("stable") -> UiKit.OK_ATTRS
            s.contains("rebalanc") -> UiKit.WARN_ATTRS
            s.contains("dead") -> UiKit.ERROR_ATTRS
            else -> SimpleTextAttributes.GRAYED_ATTRIBUTES
        }
    }

    private fun selectedGroup(): ConsumerGroupInfo? {
        val viewRow = groupsTable.selectedRow
        if (viewRow < 0) return null
        return visibleGroups.getOrNull(groupsTable.convertRowIndexToModel(viewRow))
    }

    fun setCluster(cluster: ClusterConfig?) {
        currentCluster = cluster
        groups = emptyList()
        applyFilter()
        if (cluster != null) refresh()
    }

    fun refresh() {
        val cluster = currentCluster ?: return
        statusLabel.foreground = JBColor.GRAY
        statusLabel.text = "Loading consumer groups..."
        refreshBtn.isEnabled = false
        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                val loaded = KafkaClientService.listConsumerGroups(cluster)
                SwingUtilities.invokeLater {
                    refreshBtn.isEnabled = true
                    groups = loaded
                    applyFilter()
                    statusLabel.text = "${loaded.size} consumer groups"
                }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    refreshBtn.isEnabled = true
                    statusLabel.foreground = UiKit.ERROR_COLOR
                    statusLabel.text = "Error: ${e.cause?.message ?: e.message}"
                }
            }
        }
    }

    private fun applyFilter() {
        val q = filterField.text.trim().lowercase()
        val selectedId = selectedGroup()?.groupId
        visibleGroups = groups.filter { q.isEmpty() || it.groupId.lowercase().contains(q) }
        groupsModel.rowCount = 0
        visibleGroups.forEach { g ->
            groupsModel.addRow(arrayOf<Any?>(g.groupId, g.state, g.coordinator, g.members.size, g.totalLag))
        }
        val restore = visibleGroups.indexOfFirst { it.groupId == selectedId }
        if (restore >= 0) {
            val view = groupsTable.convertRowIndexToView(restore)
            if (view >= 0) groupsTable.setRowSelectionInterval(view, view)
        } else {
            showNoSelection()
        }
    }

    private fun showNoSelection() {
        summaryPanel.removeAll()
        summaryPanel.add(UiKit.chip("", "Select a consumer group to see offsets, lag and members", SimpleTextAttributes.GRAYED_ATTRIBUTES))
        summaryPanel.revalidate()
        summaryPanel.repaint()
        offsetsModel.rowCount = 0
        membersModel.rowCount = 0
        resetOffsetsBtn.isEnabled = false
    }

    private fun showGroupDetail(group: ConsumerGroupInfo) {
        summaryPanel.removeAll()
        summaryPanel.add(UiKit.chip("Group", group.groupId, SimpleTextAttributes.REGULAR_BOLD_ATTRIBUTES))
        summaryPanel.add(UiKit.chip("State", group.state, stateAttrs(group.state)))
        summaryPanel.add(UiKit.chip("Coordinator", group.coordinator))
        summaryPanel.add(UiKit.chip("Members", group.members.size.toString()))
        summaryPanel.add(
            UiKit.chip(
                "Total lag", UiKit.formatCount(group.totalLag),
                if (group.totalLag == 0L) SimpleTextAttributes.GRAYED_ATTRIBUTES else UiKit.WARN_ATTRS
            )
        )
        summaryPanel.add(UiKit.chip("Topics", group.offsets.map { it.topic }.distinct().size.toString()))
        summaryPanel.revalidate()
        summaryPanel.repaint()

        offsetsModel.rowCount = 0
        group.offsets.forEach { o ->
            offsetsModel.addRow(arrayOf<Any?>(o.topic, o.partition, o.committedOffset, o.logEndOffset, o.lag))
        }
        membersModel.rowCount = 0
        group.members.forEach { m ->
            membersModel.addRow(arrayOf(m.clientId, m.host, m.assignments.joinToString(", ")))
        }
        resetOffsetsBtn.isEnabled = true
    }

    private fun promptResetOffsets() {
        val cluster = currentCluster ?: return
        val group = selectedGroup() ?: return
        val topics = group.offsets.map { it.topic }.distinct()
        if (topics.isEmpty()) {
            statusLabel.foreground = UiKit.WARN_COLOR
            statusLabel.text = "This group has no committed offsets to reset."
            return
        }

        val dlg = ResetOffsetsDialog(project, group.groupId, topics)
        if (!dlg.showAndGet()) return
        val topic = dlg.selectedTopic
        val toLatest = dlg.toLatest

        statusLabel.foreground = JBColor.GRAY
        statusLabel.text = "Resetting offsets..."
        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                KafkaClientService.resetConsumerGroupOffsets(cluster, group.groupId, topic, toLatest)
                SwingUtilities.invokeLater {
                    statusLabel.text = "Offsets of ${group.groupId} on $topic reset to ${if (toLatest) "LATEST" else "EARLIEST"}."
                    refresh()
                }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    statusLabel.foreground = UiKit.ERROR_COLOR
                    statusLabel.text = "Reset failed: ${e.cause?.message ?: e.message}"
                }
            }
        }
    }
}
