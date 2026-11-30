package dev.edward.kafkadebugger.ui

import com.intellij.icons.AllIcons
import com.intellij.ide.setToolTipText
import com.intellij.openapi.actionSystem.ActionUpdateThread
import com.intellij.openapi.actionSystem.AnActionEvent
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.ide.CopyPasteManager
import com.intellij.openapi.project.DumbAware
import com.intellij.openapi.project.DumbAwareAction
import com.intellij.openapi.project.DumbAwareToggleAction
import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.ComboBox
import com.intellij.openapi.ui.Messages
import com.intellij.openapi.util.text.HtmlChunk
import com.intellij.openapi.wm.ToolWindow
import com.intellij.openapi.wm.ToolWindowFactory
import com.intellij.ui.ColoredListCellRenderer
import com.intellij.ui.JBColor
import com.intellij.ui.JBSplitter
import com.intellij.ui.SimpleColoredComponent
import com.intellij.ui.SimpleTextAttributes
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBList
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.components.JBTabbedPane
import com.intellij.ui.components.JBTextField
import com.intellij.ui.content.ContentFactory
import com.intellij.util.ui.JBUI
import dev.edward.kafkadebugger.kafka.KafkaClientService
import dev.edward.kafkadebugger.model.ClusterConfig
import dev.edward.kafkadebugger.model.TopicInfo
import dev.edward.kafkadebugger.proto.ProtoRegistryService
import dev.edward.kafkadebugger.state.KafkaDebuggerSettingsState
import java.awt.BorderLayout
import java.awt.Component
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.Font
import java.awt.GridLayout
import java.awt.datatransfer.StringSelection
import java.awt.event.ActionListener
import java.awt.event.MouseAdapter
import java.awt.event.MouseEvent
import javax.swing.DefaultListModel
import javax.swing.Icon
import javax.swing.JList
import javax.swing.JPanel
import javax.swing.ListCellRenderer
import javax.swing.ListSelectionModel
import javax.swing.SwingUtilities
import javax.swing.event.DocumentEvent
import javax.swing.event.DocumentListener

class KafkaDebuggerToolWindowFactory : ToolWindowFactory, DumbAware {

    override fun shouldBeAvailable(project: Project): Boolean = true

    override fun createToolWindowContent(project: Project, toolWindow: ToolWindow) {
        val panel = KafkaDebuggerMainPanel(project)
        val content = ContentFactory.getInstance().createContent(panel, "", false)
        toolWindow.contentManager.addContent(content)
    }
}

/** Toolbar action whose enabled state is evaluated lazily (e.g. "disabled while connecting"). */
private class ToolbarAction(
    text: String,
    icon: Icon,
    private val enabled: () -> Boolean = { true },
    private val onClick: () -> Unit
) : DumbAwareAction(text, text, icon) {
    override fun actionPerformed(e: AnActionEvent) = onClick()
    override fun update(e: AnActionEvent) {
        e.presentation.isEnabled = enabled()
    }

    override fun getActionUpdateThread(): ActionUpdateThread = ActionUpdateThread.EDT
}

/** Two-line topic row: name (+ badges) on top, partitions / messages / RF underneath. Nothing is truncated to make room. */
private class TopicCellRenderer : JPanel(BorderLayout()), ListCellRenderer<TopicInfo> {
    private val title = SimpleColoredComponent().apply { isOpaque = false }
    private val subtitle = SimpleColoredComponent().apply { isOpaque = false }

    init {
        isOpaque = true
        border = JBUI.Borders.empty(3, 8)
        add(JPanel(GridLayout(2, 1, 0, 0)).apply {
            isOpaque = false
            add(title)
            add(subtitle)
        }, BorderLayout.CENTER)
    }

    override fun getListCellRendererComponent(
        list: JList<out TopicInfo>,
        value: TopicInfo?,
        index: Int,
        isSelected: Boolean,
        cellHasFocus: Boolean
    ): Component {
        background = if (isSelected) list.selectionBackground else list.background
        val fg = if (isSelected) list.selectionForeground else list.foreground
        title.foreground = fg
        subtitle.foreground = fg
        title.clear()
        subtitle.clear()
        if (value == null) return this

        title.append(value.name, SimpleTextAttributes.REGULAR_ATTRIBUTES)
        if (value.internal) title.append("  internal", UiKit.ITALIC_GRAY_ATTRS)
        if (value.partitions.any { it.isrIds.size < it.replicaIds.size }) {
            title.append("  under-replicated", UiKit.ERROR_ATTRS)
        }

        val detailAttrs = if (isSelected) SimpleTextAttributes.REGULAR_ATTRIBUTES else SimpleTextAttributes.GRAYED_ATTRIBUTES
        val msgs = if (value.totalMessages == 0L) "empty" else "${UiKit.formatCount(value.totalMessages)} msgs"
        subtitle.append(
            "${value.partitionCount} ${if (value.partitionCount == 1) "partition" else "partitions"}  ·  $msgs  ·  RF ${value.replicationFactor}",
            detailAttrs
        )
        return this
    }
}

class KafkaDebuggerMainPanel(private val project: Project) : JPanel(BorderLayout()) {

    private val settings = KafkaDebuggerSettingsState.getInstance(project)
    private val protoRegistry = ProtoRegistryService.getInstance(project)

    private var allTopics: List<TopicInfo> = emptyList()
    private val filteredTopics = mutableListOf<TopicInfo>()
    private var connecting = false
    private var suppressTopicSelection = false
    private var reloadingClusters = false

    // ---- header ----
    private val clusterCombo = ComboBox<ClusterConfig>().apply {
        preferredSize = Dimension(JBUI.scale(260), preferredSize.height)
        renderer = object : ColoredListCellRenderer<ClusterConfig>() {
            override fun customizeCellRenderer(
                list: JList<out ClusterConfig>, value: ClusterConfig?, index: Int, selected: Boolean, hasFocus: Boolean
            ) {
                if (value == null) {
                    append("No cluster configured", UiKit.ITALIC_GRAY_ATTRS)
                    return
                }
                append(value.name, SimpleTextAttributes.REGULAR_ATTRIBUTES)
                append("   ${value.bootstrapServers}", SimpleTextAttributes.GRAYED_ATTRIBUTES)
            }
        }
    }
    private val connectionLabel = JBLabel("● Not connected").apply { foreground = JBColor.GRAY }

    // ---- explorer ----
    private val topicFilterField = JBTextField().apply { emptyText.text = "Filter topics..." }
    private val topicCountLabel = JBLabel("").apply { foreground = JBColor.GRAY }
    private val topicListModel = DefaultListModel<TopicInfo>()
    private val topicList = JBList(topicListModel).apply {
        selectionMode = ListSelectionModel.SINGLE_SELECTION
        cellRenderer = TopicCellRenderer()
    }

    // ---- content ----
    private val rightTabs = JBTabbedPane()
    private var consumerPanel: ConsumerPanel
    private var producerPanel: ProducerPanel
    private val topicInspectorPanel: TopicInspectorPanel
    private val consumerGroupsPanel = ConsumerGroupsPanel(project)

    init {
        protoRegistry.reload(settings.state.protoSources)

        producerPanel = ProducerPanel(project)
        consumerPanel = ConsumerPanel(project) { topic, key, payload, headers, protoType ->
            producerPanel.preFillFromReplay(topic, key, payload, headers, protoType)
            rightTabs.selectedIndex = TAB_PRODUCER
        }
        topicInspectorPanel = TopicInspectorPanel(
            onConsume = { rightTabs.selectedIndex = TAB_MESSAGES },
            onProduce = { topic ->
                producerPanel.selectTopic(topic)
                rightTabs.selectedIndex = TAB_PRODUCER
            }
        )

        rightTabs.addTab("Messages", AllIcons.Nodes.PpWeb, consumerPanel)
        rightTabs.addTab("Producer", AllIcons.Actions.Execute, producerPanel)
        rightTabs.addTab("Topic Inspector", AllIcons.General.Information, topicInspectorPanel)
        rightTabs.addTab("Consumer Groups", AllIcons.General.Settings, consumerGroupsPanel)

        val leftExplorer = buildLeftExplorer().apply {
            minimumSize = Dimension(JBUI.scale(150), 0)
            preferredSize = Dimension(JBUI.scale(260), 0)
        }

        val splitter = JBSplitter(false, 0.26f).apply {
            setHonorComponentsMinimumSize(false)
            firstComponent = leftExplorer
            secondComponent = rightTabs
        }

        add(buildTopHeader(), BorderLayout.NORTH)
        add(splitter, BorderLayout.CENTER)

        reloadClustersCombo()
        setExplorerEmptyState()
        wireListeners()
    }

    // ------------------------------------------------------------------ layout

    private fun buildTopHeader(): JPanel {
        val clusterActions = UiKit.iconToolbar(
            "KafkaDebuggerCluster", this,
            ToolbarAction("Add cluster", AllIcons.General.Add) { addCluster() },
            ToolbarAction("Edit selected cluster", AllIcons.Actions.Edit, { selectedCluster() != null }) { editCluster() },
            ToolbarAction("Remove selected cluster", AllIcons.General.Remove, { selectedCluster() != null }) { removeCluster() },
            UiKit.separatorAction(),
            ToolbarAction("Connect / refresh", AllIcons.Actions.Refresh, { !connecting && selectedCluster() != null }) { refreshCluster() },
            UiKit.separatorAction(),
            ToolbarAction("Schemas & topic mappings (Protobuf / Avro)...", AllIcons.FileTypes.JsonSchema) { openSchemaSettings() }
        )

        // Wraps instead of clipping when the tool window is narrow or docked at the side.
        return JPanel(WrapLayout(FlowLayout.LEFT, JBUI.scale(8), JBUI.scale(2))).apply {
            border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(2, 4))
            add(UiKit.labeled("Cluster", clusterCombo))
            add(clusterActions)
            add(connectionLabel)
        }
    }

    private fun buildLeftExplorer(): JPanel {
        val toolbar = UiKit.iconToolbar(
            "KafkaDebuggerTopics", this,
            ToolbarAction("Create topic", AllIcons.General.Add, { selectedCluster() != null }) { createTopicDialog() },
            ToolbarAction("Delete selected topic", AllIcons.Actions.GC, { topicList.selectedIndex >= 0 }) { deleteSelectedTopic() },
            object : DumbAwareToggleAction("Show internal topics", "Show internal topics", AllIcons.General.Filter) {
                override fun isSelected(e: AnActionEvent): Boolean = settings.state.showInternalTopics
                override fun setSelected(e: AnActionEvent, state: Boolean) {
                    settings.state.showInternalTopics = state
                    if (selectedCluster() != null) refreshCluster()
                }

                override fun getActionUpdateThread(): ActionUpdateThread = ActionUpdateThread.EDT
            }
        )

        val header = JPanel(BorderLayout()).apply {
            border = JBUI.Borders.empty(2, 8, 0, 2)
            add(JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(6), 0)).apply {
                isOpaque = false
                add(JBLabel("Topics").apply { font = font.deriveFont(Font.BOLD) })
                add(topicCountLabel)
            }, BorderLayout.CENTER)
            add(toolbar, BorderLayout.EAST)
        }
        val searchBar = JPanel(BorderLayout()).apply {
            border = JBUI.Borders.empty(2, 8, 4, 8)
            add(topicFilterField, BorderLayout.CENTER)
        }
        val top = JPanel(BorderLayout()).apply {
            add(header, BorderLayout.NORTH)
            add(searchBar, BorderLayout.SOUTH)
        }

        return JPanel(BorderLayout()).apply {
            border = javax.swing.BorderFactory.createMatteBorder(0, 0, 0, 1, JBColor.border())
            add(top, BorderLayout.NORTH)
            add(JBScrollPane(topicList).apply { border = UiKit.topBorder() }, BorderLayout.CENTER)
        }
    }

    // ------------------------------------------------------------------ wiring

    private fun wireListeners() {
        topicFilterField.document.addDocumentListener(object : DocumentListener {
            override fun insertUpdate(e: DocumentEvent?) = applyTopicFilter()
            override fun removeUpdate(e: DocumentEvent?) = applyTopicFilter()
            override fun changedUpdate(e: DocumentEvent?) = applyTopicFilter()
        })

        // Selection (mouse or keyboard) drives every tab, so arrow-key browsing works too.
        topicList.addListSelectionListener { e ->
            if (e.valueIsAdjusting || suppressTopicSelection) return@addListSelectionListener
            selectedTopic()?.let { onTopicSelected(it) }
        }
        topicList.addMouseListener(object : MouseAdapter() {
            override fun mouseClicked(e: MouseEvent) {
                if (e.clickCount == 2 && SwingUtilities.isLeftMouseButton(e) && selectedTopic() != null) {
                    rightTabs.selectedIndex = TAB_MESSAGES
                }
            }
        })
        UiKit.installPopup(
            topicList,
            onBeforeShow = { e ->
                val i = topicList.locationToIndex(e.point)
                if (i >= 0 && topicList.getCellBounds(i, i)?.contains(e.point) == true) topicList.selectedIndex = i
            }
        ) {
            val t = selectedTopic()
            if (t == null) emptyList()
            else listOf(
                "View messages" to { rightTabs.selectedIndex = TAB_MESSAGES },
                "Produce to topic" to {
                    producerPanel.selectTopic(t.name)
                    rightTabs.selectedIndex = TAB_PRODUCER
                },
                "Copy topic name" to {
                    @Suppress("UsePropertyAccessSyntax")
                    CopyPasteManager.getInstance().setContents(StringSelection(t.name))
                },
                null,
                "Delete topic..." to { deleteSelectedTopic() }
            )
        }
        // Switching cluster drops the old cluster's topics so the explorer never shows stale data.
        clusterCombo.addActionListener {
            if (reloadingClusters) return@addActionListener
            allTopics = emptyList()
            applyTopicFilter()
            setConnectionState("Not connected", JBColor.GRAY)
            setExplorerEmptyState()
        }
    }

    private fun onTopicSelected(topic: TopicInfo) {
        consumerPanel.selectTopic(topic)
        producerPanel.selectTopic(topic.name)
        selectedCluster()?.let { topicInspectorPanel.loadTopic(it, topic.name) }
    }

    private fun selectedTopic(): TopicInfo? = topicList.selectedValue

    // ------------------------------------------------------------------ cluster actions

    private fun addCluster() {
        val dlg = ClusterDialog(project)
        if (dlg.showAndGet()) {
            val cfg = dlg.buildClusterConfig()
            settings.state.clusters.add(cfg)
            reloadClustersCombo(selectId = cfg.id)
            refreshCluster()
        }
    }

    private fun editCluster() {
        val current = selectedCluster() ?: return
        val dlg = ClusterDialog(project, current)
        if (dlg.showAndGet()) {
            val updated = dlg.buildClusterConfig()
            val idx = settings.state.clusters.indexOfFirst { it.id == current.id }
            if (idx >= 0) {
                settings.state.clusters[idx] = updated
                reloadClustersCombo(selectId = updated.id)
                refreshCluster()
            }
        }
    }

    private fun removeCluster() {
        val current = selectedCluster() ?: return
        val confirm = Messages.showYesNoDialog(
            project,
            "Remove cluster '${current.name}'?",
            "Remove Cluster",
            Messages.getQuestionIcon()
        )
        if (confirm == Messages.YES) {
            settings.state.clusters.removeIf { it.id == current.id }
            reloadClustersCombo()
            allTopics = emptyList()
            applyTopicFilter()
            setConnectionState("Not connected", JBColor.GRAY)
        }
    }

    private fun openSchemaSettings() {
        val dlg = ProtoSettingsDialog(project)
        if (dlg.showAndGet()) {
            consumerPanel.refreshProtoTypesCombo()
            producerPanel.refreshProtoTypesCombo()
        }
    }

    private fun reloadClustersCombo(selectId: String? = null) {
        val prevId = selectId ?: selectedCluster()?.id
        reloadingClusters = true
        try {
            clusterCombo.removeAllItems()
            settings.state.clusters.forEach { clusterCombo.addItem(it) }
            if (prevId != null) {
                val match = settings.state.clusters.firstOrNull { it.id == prevId }
                if (match != null) clusterCombo.selectedItem = match
            }
        } finally {
            reloadingClusters = false
        }
        setExplorerEmptyState()
    }

    private fun selectedCluster(): ClusterConfig? = clusterCombo.selectedItem as? ClusterConfig

    // ------------------------------------------------------------------ connection state

    private fun setConnectionState(text: String, color: java.awt.Color) {
        val shown = if (text.length > 90) text.take(90) + "..." else text
        connectionLabel.text = "● $shown"
        connectionLabel.foreground = color
        connectionLabel.setToolTipText(HtmlChunk.text(text))
    }

    private fun setExplorerEmptyState() {
        topicList.emptyText.clear()
        if (selectedCluster() == null) {
            topicList.emptyText.text = "No cluster configured"
            topicList.emptyText.appendSecondaryText(
                "Add a cluster", SimpleTextAttributes.LINK_ATTRIBUTES, ActionListener { addCluster() }
            )
        } else {
            topicList.emptyText.text = "Not connected"
            topicList.emptyText.appendSecondaryText(
                "Connect", SimpleTextAttributes.LINK_ATTRIBUTES, ActionListener { refreshCluster() }
            )
        }
    }

    private fun refreshCluster() {
        val cluster = selectedCluster() ?: return
        connecting = true
        setConnectionState("Connecting to ${cluster.bootstrapServers}...", JBColor.GRAY)

        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                val topics = KafkaClientService.listTopics(cluster, settings.state.showInternalTopics)
                SwingUtilities.invokeLater {
                    connecting = false
                    allTopics = topics
                    applyTopicFilter()
                    consumerPanel.setClusterAndTopics(cluster, topics)
                    producerPanel.setClusterAndTopics(cluster, topics)
                    consumerGroupsPanel.setCluster(cluster)
                    setConnectionState("${cluster.name} · ${topics.size} topics", UiKit.OK_COLOR)
                    topicList.emptyText.clear()
                    topicList.emptyText.text = "No topics"
                }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    connecting = false
                    setConnectionState("Connection failed: ${e.cause?.message ?: e.message}", UiKit.ERROR_COLOR)
                    setExplorerEmptyState()
                }
            }
        }
    }

    // ------------------------------------------------------------------ topics

    private fun applyTopicFilter() {
        val q = topicFilterField.text.trim().lowercase()
        val keep = selectedTopic()?.name
        filteredTopics.clear()
        suppressTopicSelection = true
        try {
            topicListModel.clear()
            allTopics.filter { q.isEmpty() || it.name.lowercase().contains(q) }.forEach { t ->
                filteredTopics.add(t)
                topicListModel.addElement(t)
            }
            if (keep != null) {
                val i = filteredTopics.indexOfFirst { it.name == keep }
                if (i >= 0) topicList.selectedIndex = i
            }
        } finally {
            suppressTopicSelection = false
        }
        topicCountLabel.text = when {
            allTopics.isEmpty() -> ""
            filteredTopics.size == allTopics.size -> "${allTopics.size}"
            else -> "${filteredTopics.size} / ${allTopics.size}"
        }
    }

    private fun createTopicDialog() {
        val cluster = selectedCluster() ?: return
        val dlg = CreateTopicDialog(project)
        if (!dlg.showAndGet()) return

        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                KafkaClientService.createTopic(cluster, dlg.topicName, dlg.partitions, dlg.replicationFactor)
                SwingUtilities.invokeLater { refreshCluster() }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    Messages.showErrorDialog(project, "Create topic failed: ${e.cause?.message ?: e.message}", "Error")
                }
            }
        }
    }

    private fun deleteSelectedTopic() {
        val cluster = selectedCluster() ?: return
        val topic = selectedTopic() ?: return

        val confirm = Messages.showYesNoDialog(
            project,
            "Delete topic '${topic.name}'? This cannot be undone.",
            "Delete Topic",
            Messages.getWarningIcon()
        )
        if (confirm != Messages.YES) return

        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                KafkaClientService.deleteTopic(cluster, topic.name)
                SwingUtilities.invokeLater { refreshCluster() }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    Messages.showErrorDialog(project, "Delete topic failed: ${e.cause?.message ?: e.message}", "Error")
                }
            }
        }
    }

    private companion object {
        const val TAB_MESSAGES = 0
        const val TAB_PRODUCER = 1
    }
}
