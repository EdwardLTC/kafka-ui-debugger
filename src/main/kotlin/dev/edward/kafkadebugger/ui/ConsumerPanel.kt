package dev.edward.kafkadebugger.ui

import com.intellij.icons.AllIcons
import com.intellij.ide.setToolTipText
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.ide.CopyPasteManager
import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.ComboBox
import com.intellij.openapi.util.text.HtmlChunk
import com.intellij.ui.ColoredListCellRenderer
import com.intellij.ui.JBColor
import com.intellij.ui.JBSplitter
import com.intellij.ui.SimpleTextAttributes
import com.intellij.ui.components.JBCheckBox
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.components.JBTextField
import com.intellij.ui.table.JBTable
import com.intellij.ui.treeStructure.Tree
import com.intellij.util.ui.JBUI
import dev.edward.kafkadebugger.kafka.KafkaClientService
import dev.edward.kafkadebugger.model.*
import dev.edward.kafkadebugger.proto.DecodedPayload
import dev.edward.kafkadebugger.proto.ProtoRegistryService
import dev.edward.kafkadebugger.proto.ProtoTreeNode
import dev.edward.kafkadebugger.state.KafkaDebuggerSettingsState
import java.awt.BorderLayout
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.datatransfer.StringSelection
import java.awt.event.MouseAdapter
import java.awt.event.MouseEvent
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicBoolean
import javax.swing.*
import javax.swing.event.DocumentEvent
import javax.swing.event.DocumentListener
import javax.swing.table.DefaultTableModel
import javax.swing.tree.DefaultMutableTreeNode
import javax.swing.tree.DefaultTreeModel

/**
 * Message debugger.
 *
 * Layout: a wrapping query bar, a message table with its own filter bar, and a dialog for message details.
 */
class ConsumerPanel(
    private val project: Project,
    private val onReplayRequested: (topic: String, key: String?, payload: String, headers: List<MessageHeader>, protoType: String?) -> Unit
) : JPanel(BorderLayout()) {

    private val settings = KafkaDebuggerSettingsState.getInstance(project)
    private val protoRegistry = ProtoRegistryService.getInstance(project)

    private var currentCluster: ClusterConfig? = null
    private var currentTopicInfo: TopicInfo? = null
    private val stopSignal = AtomicBoolean(true)

    // Data: allRecords / decodedList / previews are parallel lists; filteredIdx maps table model rows -> allRecords index.
    private val allRecords = mutableListOf<KafkaMessageRecord>()
    private val decodedList = mutableListOf<DecodedPayload>()
    private val previews = mutableListOf<String>()
    private val filteredIdx = mutableListOf<Int>()
    private var selectedIdx: Int? = null

    // ---- Query bar ----
    private val topicCombo = ComboBox<String>().apply {
        isEditable = true
        preferredSize = Dimension(JBUI.scale(220), preferredSize.height)
    }
    private val partitionCombo = ComboBox(arrayOf("All"))
    private val modeCombo = ComboBox(ConsumeMode.entries.toTypedArray()).apply {
        renderer = object : ColoredListCellRenderer<ConsumeMode>() {
            override fun customizeCellRenderer(
                list: JList<out ConsumeMode>, value: ConsumeMode?, index: Int, selected: Boolean, hasFocus: Boolean
            ) {
                if (value != null) append(modeLabel(value))
            }
        }
    }
    private val paramLabel = JBLabel("Count").apply { foreground = JBColor.GRAY }
    private val paramField = JBTextField("100", 8)
    private val paramPanel = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(4), 0)).apply {
        isOpaque = false
        add(paramLabel)
        add(paramField)
    }
    private val liveTailCheck = JBCheckBox("Live tail", false).apply {
        setToolTipText(HtmlChunk.text("Keep polling for new messages until you press Stop (pair with 'Latest' to see only new ones)"))
    }
    private val consumeButton = JButton("Consume", AllIcons.Actions.Execute)
    private val clearButton = JButton("Clear")

    private val protoTypeCombo = ComboBox<String>().apply {
        preferredSize = Dimension(JBUI.scale(260), preferredSize.height)
    }
    private val detailProtoTypeCombo = ComboBox<String>().apply {
        preferredSize = Dimension(JBUI.scale(260), preferredSize.height)
    }
    private val stripConfluentCheck = JBCheckBox("Strip Confluent header", false).apply {
        setToolTipText(HtmlChunk.text("Strip the 5-byte Confluent Schema Registry wire header before decoding"))
    }
    private var refreshingProtoTypes = false

    // ---- Table bar ----
    private val filterField = JBTextField(22).apply {
        emptyText.text = "Filter by key, value, offset, header..."
    }
    private val countLabel = JBLabel("0 messages").apply { foreground = JBColor.GRAY }
    private val autoScrollCheck = JBCheckBox("Auto-scroll", true)
    private val statusLabel = JBLabel("Ready.").apply { foreground = JBColor.GRAY }
    private val inspectButton = JButton("Inspect").apply { isEnabled = false }

    private val timeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
        .withZone(ZoneId.systemDefault())

    private val messageTableModel = object : DefaultTableModel(
        arrayOf("Offset", "Part", "Timestamp", "Key", "Value", "Size", "Headers"), 0
    ) {
        override fun isCellEditable(row: Int, column: Int) = false
        override fun getColumnClass(columnIndex: Int): Class<*> = when (columnIndex) {
            0 -> Long::class.javaObjectType
            1, 5, 6 -> Int::class.javaObjectType
            else -> String::class.java
        }
    }
    private val messageTable = JBTable(messageTableModel).apply {
        setSelectionMode(ListSelectionModel.SINGLE_SELECTION)
        autoResizeMode = JTable.AUTO_RESIZE_SUBSEQUENT_COLUMNS
        autoCreateRowSorter = true
        rowHeight = JBUI.scale(22)
        emptyText.text = "No messages"
        emptyText.appendSecondaryText("Pick a topic and press Consume", SimpleTextAttributes.GRAYED_ATTRIBUTES, null)

        val cm = columnModel
        cm.getColumn(0).apply {
            preferredWidth = JBUI.scale(70); minWidth = JBUI.scale(50)
            cellRenderer =
                CellRenderer(SwingConstants.RIGHT) { v -> v.toString() to SimpleTextAttributes.REGULAR_ATTRIBUTES }
        }
        cm.getColumn(1).apply {
            preferredWidth = JBUI.scale(40); minWidth = JBUI.scale(34); maxWidth = JBUI.scale(70)
            cellRenderer =
                CellRenderer(SwingConstants.CENTER) { v -> v.toString() to SimpleTextAttributes.GRAYED_ATTRIBUTES }
        }
        cm.getColumn(2).apply {
            preferredWidth = JBUI.scale(160); minWidth = JBUI.scale(110)
            cellRenderer = CellRenderer.gray()
        }
        cm.getColumn(3).apply {
            preferredWidth = JBUI.scale(140); minWidth = JBUI.scale(60)
            cellRenderer = CellRenderer.nullable()
        }
        cm.getColumn(4).apply {
            preferredWidth = JBUI.scale(420); minWidth = JBUI.scale(100)
            cellRenderer = CellRenderer { v -> v?.toString().orEmpty() to SimpleTextAttributes.REGULAR_ATTRIBUTES }
        }
        cm.getColumn(5).apply {
            preferredWidth = JBUI.scale(64); minWidth = JBUI.scale(50); maxWidth = JBUI.scale(100)
            cellRenderer = CellRenderer.bytes()
        }
        cm.getColumn(6).apply {
            preferredWidth = JBUI.scale(60); minWidth = JBUI.scale(40); maxWidth = JBUI.scale(80)
            cellRenderer = CellRenderer(SwingConstants.CENTER) { v ->
                val n = (v as? Number)?.toInt() ?: 0
                (if (n == 0) "-" else n.toString()) to SimpleTextAttributes.GRAYED_ATTRIBUTES
            }
        }
    }

    // ---- Message detail dialog content ----
    private val metaPanel =
        JPanel(WrapLayout(FlowLayout.LEFT, JBUI.scale(14), JBUI.scale(2))).apply { isOpaque = false }
    private val decodedView = CodeView(project, editable = false, extension = "json")
    private val keyView = CodeView(project, editable = false, extension = "txt", lineNumbers = false)
    private val rawView = CodeView(project, editable = false, extension = "txt", lineNumbers = false)
    private val hexView = CodeView(project, editable = false, extension = "txt", lineNumbers = false)
    private val wrapCheck = JBCheckBox("Wrap lines", false)

    private val headersTableModel = object : DefaultTableModel(arrayOf("Header", "Value (UTF-8)", "Hex"), 0) {
        override fun isCellEditable(row: Int, column: Int) = false
    }
    private val headersTable = JBTable(headersTableModel).apply {
        rowHeight = JBUI.scale(22)
        emptyText.text = "No headers"
    }
    private val protoTree = Tree(DefaultTreeModel(DefaultMutableTreeNode("Select a message to inspect")))
    private val viewCards = java.awt.CardLayout()
    private val viewHost = JPanel(viewCards)
    private val viewButtons = linkedMapOf<String, JToggleButton>()
    private val copyValueLink = UiKit.link("Copy value") { copyValue() }
    private val copyKeyLink = UiKit.link("Copy key") { copyKey() }
    private val replayLink = UiKit.link("Replay in Producer") { replaySelectedMessage() }
    private lateinit var detailPanel: JPanel

    init {
        refreshProtoTypesCombo()
        buildLayout()
        wireListeners()
        updateParamField()
        showNothingSelected()
    }

    // ------------------------------------------------------------------ layout

    private fun buildLayout() {
        val gap = JBUI.scale(10)

        val buttons = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(4), 0)).apply {
            isOpaque = false
            add(consumeButton)
            add(clearButton)
        }

        // One wrapping bar: when the tool window is narrow, groups drop to the next row instead of being clipped.
        val queryBar = JPanel(WrapLayout(FlowLayout.LEFT, gap, JBUI.scale(4))).apply {
            border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(2, 4))
            add(UiKit.labeled("Topic", topicCombo))
            add(UiKit.labeled("Partition", partitionCombo))
            add(UiKit.labeled("From", modeCombo))
            add(paramPanel)
            add(liveTailCheck)
            add(buttons)
        }

        val tableBar = JPanel(WrapLayout(FlowLayout.LEFT, gap, JBUI.scale(2))).apply {
            border = JBUI.Borders.empty(0, 4)
            add(filterField)
            add(countLabel)
            add(inspectButton)
            add(UiKit.labeled("Decode as", protoTypeCombo))
            add(stripConfluentCheck)
            add(autoScrollCheck)
            add(statusLabel)
        }
        val tablePanel = JPanel(BorderLayout()).apply {
            add(tableBar, BorderLayout.NORTH)
            add(JBScrollPane(messageTable).apply { border = UiKit.topBorder() }, BorderLayout.CENTER)
        }

        val keyAndHeaders = JBSplitter(true, 0.35f).apply {
            setHonorComponentsMinimumSize(false)
            firstComponent = JPanel(BorderLayout()).apply {
                add(UiKit.sectionTitle("Key"), BorderLayout.NORTH)
                add(keyView, BorderLayout.CENTER)
            }
            secondComponent = JPanel(BorderLayout()).apply {
                add(UiKit.sectionTitle("Headers"), BorderLayout.NORTH)
                add(JBScrollPane(headersTable).apply { border = UiKit.topBorder() }, BorderLayout.CENTER)
            }
        }

        // Message details: view switches and actions above metadata and the selected content.
        val views = listOf(
            Triple("decoded", "Decoded", decodedView as JComponent),
            Triple("tree", "Tree", JBScrollPane(protoTree) as JComponent),
            Triple(VIEW_KEY, "Key & Headers", keyAndHeaders as JComponent),
            Triple("raw", "Raw", rawView as JComponent),
            Triple("hex", "Hex", hexView as JComponent)
        )
        val viewGroup = ButtonGroup()
        val switcher = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(2), 0)).apply { isOpaque = false }
        views.forEach { (id, title, comp) ->
            viewHost.add(comp, id)
            val btn = JToggleButton(title).apply {
                isFocusable = false
                addActionListener { viewCards.show(viewHost, id) }
            }
            viewButtons[id] = btn
            viewGroup.add(btn)
            switcher.add(btn)
        }
        viewButtons["decoded"]?.isSelected = true

        val actions = JPanel(FlowLayout(FlowLayout.LEFT, gap, 0)).apply {
            isOpaque = false
            add(UiKit.labeled("Decode as", detailProtoTypeCombo))
            add(copyValueLink)
            add(copyKeyLink)
            add(replayLink)
            add(wrapCheck)
        }
        val viewBar = JPanel(WrapLayout(FlowLayout.LEFT, gap, JBUI.scale(3))).apply {
            isOpaque = false
            add(switcher)
            add(actions)
        }
        val detailHeader = JPanel(BorderLayout()).apply {
            border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(2, 4))
            add(viewBar, BorderLayout.NORTH)
            add(metaPanel, BorderLayout.CENTER)
        }
        detailPanel = JPanel(BorderLayout()).apply {
            add(detailHeader, BorderLayout.NORTH)
            add(viewHost, BorderLayout.CENTER)
        }

        add(queryBar, BorderLayout.NORTH)
        add(tablePanel, BorderLayout.CENTER)
    }

    private fun modeLabel(mode: ConsumeMode): String = when (mode) {
        ConsumeMode.LAST_N -> "Last N messages"
        ConsumeMode.EARLIEST -> "Earliest"
        ConsumeMode.LATEST -> "Latest (new only)"
        ConsumeMode.FROM_OFFSET -> "Offset"
        ConsumeMode.FROM_TIMESTAMP -> "Timestamp"
    }

    // ------------------------------------------------------------------ listeners

    private fun wireListeners() {
        consumeButton.addActionListener {
            if (stopSignal.get()) startConsume() else stopConsume()
        }
        clearButton.addActionListener {
            resetData()
            setStatus("Cleared.")
        }
        inspectButton.addActionListener { inspectSelectedMessage() }
        modeCombo.addActionListener { updateParamField() }
        topicCombo.addActionListener { applyTopicMapping() }
        protoTypeCombo.addActionListener {
            if (!refreshingProtoTypes) {
                if (detailProtoTypeCombo.selectedItem != protoTypeCombo.selectedItem) {
                    detailProtoTypeCombo.selectedItem = protoTypeCombo.selectedItem
                }
                redecodeVisibleMessages()
            }
        }
        detailProtoTypeCombo.addActionListener {
            if (!refreshingProtoTypes && protoTypeCombo.selectedItem != detailProtoTypeCombo.selectedItem) {
                protoTypeCombo.selectedItem = detailProtoTypeCombo.selectedItem
            }
        }
        stripConfluentCheck.addActionListener { redecodeVisibleMessages() }
        wrapCheck.addActionListener {
            listOf(decodedView, keyView, rawView, hexView).forEach { it.setSoftWrap(wrapCheck.isSelected) }
        }
        filterField.document.addDocumentListener(object : DocumentListener {
            override fun insertUpdate(e: DocumentEvent?) = applyFilter()
            override fun removeUpdate(e: DocumentEvent?) = applyFilter()
            override fun changedUpdate(e: DocumentEvent?) = applyFilter()
        })

        messageTable.selectionModel.addListSelectionListener { e ->
            if (e.valueIsAdjusting) return@addListSelectionListener
            val viewRow = messageTable.selectedRow
            if (viewRow < 0) return@addListSelectionListener
            val modelRow = messageTable.convertRowIndexToModel(viewRow)
            filteredIdx.getOrNull(modelRow)?.let {
                selectedIdx = it
                inspectButton.isEnabled = true
            }
        }
        messageTable.addMouseListener(object : MouseAdapter() {
            override fun mouseClicked(e: MouseEvent) {
                if (e.clickCount == 2 && SwingUtilities.isLeftMouseButton(e)) inspectSelectedMessage()
            }
        })
        UiKit.installPopup(
            messageTable,
            onBeforeShow = { e ->
                val r = messageTable.rowAtPoint(e.point)
                if (r >= 0) messageTable.setRowSelectionInterval(r, r)
            }
        ) {
            if (selectedIdx == null) emptyList()
            else listOf(
                "Inspect message" to { inspectSelectedMessage() },
                null,
                "Copy value" to { copyValue() },
                "Copy key" to { copyKey() },
                "Copy offset" to { copyText(allRecords[selectedIdx!!].offset.toString()) },
                "Replay in Producer" to { replaySelectedMessage() },
            )
        }
    }

    private fun updateParamField() {
        when (modeCombo.selectedItem as ConsumeMode) {
            ConsumeMode.LAST_N -> {
                paramPanel.isVisible = true
                paramLabel.text = "Count"
                paramField.text = settings.state.defaultConsumeLimit.toString()
                paramField.setToolTipText(HtmlChunk.text("Number of latest messages (max 5000)"))
            }

            ConsumeMode.FROM_OFFSET -> {
                paramPanel.isVisible = true
                paramLabel.text = "Offset"
                paramField.text = "0"
                paramField.setToolTipText(HtmlChunk.text("Start offset"))
            }

            ConsumeMode.FROM_TIMESTAMP -> {
                paramPanel.isVisible = true
                paramLabel.text = "Epoch ms"
                paramField.text = (System.currentTimeMillis() - 3600_000L).toString()
                paramField.setToolTipText(HtmlChunk.text("Start timestamp in epoch milliseconds (default: 1 hour ago)"))
            }

            else -> paramPanel.isVisible = false
        }
        (paramPanel.parent as? JPanel)?.apply { revalidate(); repaint() }
    }

    // ------------------------------------------------------------------ public API (used by the main panel)

    fun setClusterAndTopics(cluster: ClusterConfig?, topics: List<TopicInfo>) {
        currentCluster = cluster
        val prev = topicCombo.selectedItem?.toString()
        topicCombo.removeAllItems()
        topics.forEach { topicCombo.addItem(it.name) }
        if (prev != null && topics.any { it.name == prev }) {
            topicCombo.selectedItem = prev
        }
    }

    fun selectTopic(topicInfo: TopicInfo) {
        currentTopicInfo = topicInfo
        topicCombo.selectedItem = topicInfo.name
        partitionCombo.removeAllItems()
        partitionCombo.addItem("All")
        topicInfo.partitions.forEach { partitionCombo.addItem(it.partition.toString()) }
        applyTopicMapping()
    }

    fun refreshProtoTypesCombo() {
        val prev = protoTypeCombo.selectedItem?.toString()
        val types = listOf(AUTO_SCHEMA) + protoRegistry.getAvailableMessageTypes()
        refreshingProtoTypes = true
        try {
            listOf(protoTypeCombo, detailProtoTypeCombo).forEach { combo ->
                combo.removeAllItems()
                types.forEach { combo.addItem(it) }
                combo.selectedItem = prev?.takeIf { it in types } ?: AUTO_SCHEMA
            }
        } finally {
            refreshingProtoTypes = false
        }
        if (allRecords.isNotEmpty()) redecodeVisibleMessages()
    }

    fun stopConsume() {
        stopSignal.set(true)
        setRunning(false)
        setStatus("Stopped (${allRecords.size} messages).")
    }

    // ------------------------------------------------------------------ consume

    private fun applyTopicMapping() {
        val topic = topicCombo.selectedItem?.toString()?.trim() ?: return
        val mapping = settings.findMappingForTopic(topic)
        if (mapping != null) {
            protoTypeCombo.selectedItem = mapping.messageFullName
            stripConfluentCheck.isSelected = mapping.stripConfluentHeader
        }
    }

    private fun selectedProtoType(): String? {
        val sel = protoTypeCombo.selectedItem?.toString()
        return if (sel.isNullOrBlank() || sel == AUTO_SCHEMA) null else sel
    }

    private fun setRunning(running: Boolean) {
        consumeButton.text = if (running) "Stop" else "Consume"
        consumeButton.icon = if (running) AllIcons.Actions.Suspend else AllIcons.Actions.Execute
    }

    private fun setStatus(text: String, error: Boolean = false) {
        statusLabel.foreground = if (error) UiKit.ERROR_COLOR else JBColor.GRAY
        statusLabel.text = text
        statusLabel.setToolTipText(HtmlChunk.text(text))
    }

    private fun startConsume() {
        val cluster = currentCluster
        if (cluster == null) {
            setStatus("No cluster selected.", error = true)
            return
        }
        val topic = topicCombo.selectedItem?.toString()?.trim()
        if (topic.isNullOrBlank()) {
            setStatus("Select a topic first.", error = true)
            return
        }

        val partSel = partitionCombo.selectedItem?.toString()
        val partition = if (partSel == null || partSel == "All") null else partSel.toIntOrNull()
        val mode = modeCombo.selectedItem as ConsumeMode
        val paramVal = paramField.text.trim().toLongOrNull() ?: 100L

        val request = ConsumeRequest(
            cluster = cluster,
            topic = topic,
            partition = partition,
            mode = mode,
            limit = if (mode == ConsumeMode.LAST_N) paramVal.toInt().coerceIn(1, 5000) else 500,
            startOffset = if (mode == ConsumeMode.FROM_OFFSET) paramVal else 0L,
            startTimestamp = if (mode == ConsumeMode.FROM_TIMESTAMP) paramVal else System.currentTimeMillis() - 3600_000L,
            liveTail = liveTailCheck.isSelected
        )

        resetData()

        stopSignal.set(false)
        setRunning(true)
        setStatus(if (request.liveTail) "Live tailing $topic..." else "Consuming $topic...")

        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                KafkaClientService.consumeMessages(request, stopSignal) { batch ->
                    SwingUtilities.invokeLater { appendRecords(batch) }
                }
                SwingUtilities.invokeLater {
                    stopSignal.set(true)
                    setRunning(false)
                    setStatus("Done (${allRecords.size} messages).")
                }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    stopSignal.set(true)
                    setRunning(false)
                    setStatus("Error: ${e.cause?.message ?: e.message}", error = true)
                }
            }
        }
    }

    // ------------------------------------------------------------------ data

    private fun resetData() {
        allRecords.clear()
        decodedList.clear()
        previews.clear()
        filteredIdx.clear()
        selectedIdx = null
        messageTableModel.rowCount = 0
        updateCount()
        showNothingSelected()
    }

    private fun previewOf(decoded: DecodedPayload): String =
        decoded.prettyJson.replace(WHITESPACE, " ").trim().take(200)

    private fun matches(query: String, rec: KafkaMessageRecord, preview: String): Boolean {
        return query.isEmpty() || (rec.keyAsUtf8() ?: "").lowercase().contains(query) ||
                preview.lowercase().contains(query) ||
                rec.offset.toString().contains(query) ||
                rec.headers.any { it.key.lowercase().contains(query) || it.valueAsUtf8().lowercase().contains(query) }
    }

    private fun addRow(idx: Int) {
        val rec = allRecords[idx]
        filteredIdx.add(idx)
        messageTableModel.addRow(
            arrayOf<Any?>(
                rec.offset,
                rec.partition,
                timeFormatter.format(Instant.ofEpochMilli(rec.timestamp)),
                rec.keyAsUtf8().orEmpty(),
                previews[idx],
                rec.valueBytes?.size ?: 0,
                rec.headers.size
            )
        )
    }

    /** Incremental: only new rows are added, so live tail does not rebuild the whole table on every batch. */
    private fun appendRecords(batch: List<KafkaMessageRecord>) {
        val protoType = selectedProtoType()
        val strip = stripConfluentCheck.isSelected
        val query = filterField.text.trim().lowercase()
        for (rec in batch) {
            val decoded = protoRegistry.decode(rec.valueBytes, protoType, strip)
            allRecords.add(rec)
            decodedList.add(decoded)
            previews.add(previewOf(decoded))
            val idx = allRecords.size - 1
            if (matches(query, rec, previews[idx])) addRow(idx)
        }
        updateCount()
        setStatus(if (stopSignal.get()) "Loaded ${allRecords.size} messages." else "Receiving... ${allRecords.size} messages")
        if (liveTailCheck.isSelected && autoScrollCheck.isSelected && messageTable.rowCount > 0) {
            val last = messageTable.rowCount - 1
            messageTable.scrollRectToVisible(messageTable.getCellRect(last, 0, true))
        }
    }

    private fun redecodeVisibleMessages() {
        val protoType = selectedProtoType()
        val strip = stripConfluentCheck.isSelected
        decodedList.clear()
        previews.clear()
        allRecords.forEach { rec ->
            val d = protoRegistry.decode(rec.valueBytes, protoType, strip)
            decodedList.add(d)
            previews.add(previewOf(d))
        }
        applyFilter()
        selectedIdx?.let {
            showRecordDetail(it)
            inspectButton.isEnabled = true
        }
    }

    private fun applyFilter() {
        val query = filterField.text.trim().lowercase()
        val keepSelected = selectedIdx
        filteredIdx.clear()
        messageTableModel.rowCount = 0
        for (idx in allRecords.indices) {
            if (matches(query, allRecords[idx], previews[idx])) addRow(idx)
        }
        updateCount()
        if (keepSelected != null) {
            val modelRow = filteredIdx.indexOf(keepSelected)
            if (modelRow >= 0) {
                val viewRow = messageTable.convertRowIndexToView(modelRow)
                if (viewRow >= 0) messageTable.setRowSelectionInterval(viewRow, viewRow)
            }
        }
    }

    private fun updateCount() {
        countLabel.text = if (filteredIdx.size == allRecords.size) {
            "${allRecords.size} messages"
        } else {
            "${filteredIdx.size} of ${allRecords.size} messages"
        }
    }

    // ------------------------------------------------------------------ detail

    private fun showNothingSelected() {
        selectedIdx = null
        inspectButton.isEnabled = false
        metaPanel.removeAll()
        decodedView.text = ""
        rawView.text = ""
        hexView.text = ""
        keyView.text = ""
        headersTableModel.rowCount = 0
        viewButtons[VIEW_KEY]?.text = "Key & Headers"
        protoTree.model = DefaultTreeModel(DefaultMutableTreeNode("Select a message to inspect"))
        listOf(copyValueLink, copyKeyLink, replayLink).forEach { it.isEnabled = false }
    }

    private fun showRecordDetail(idx: Int) {
        val rec = allRecords.getOrNull(idx) ?: return
        val decoded = decodedList.getOrNull(idx) ?: return
        selectedIdx = idx

        // Metadata: every fact is visible at once and wraps when needed.
        metaPanel.removeAll()
        metaPanel.add(UiKit.chip("Partition", rec.partition.toString()))
        metaPanel.add(UiKit.chip("Offset", rec.offset.toString()))
        metaPanel.add(UiKit.chip("Time", timeFormatter.format(Instant.ofEpochMilli(rec.timestamp))))
        metaPanel.add(UiKit.chip("Size", UiKit.formatBytes(rec.valueBytes?.size ?: 0)))
        metaPanel.add(UiKit.chip("Headers", rec.headers.size.toString()))
        val key = rec.keyAsUtf8()
        metaPanel.add(
            if (key == null) UiKit.chip("Key", "<null>", UiKit.ITALIC_GRAY_ATTRS)
            else UiKit.chip("Key", if (key.length > 60) key.take(60) + "..." else key).also {
                it.setToolTipText(HtmlChunk.text(key))
            }
        )
        val decoderAttrs = if (decoded.errorNote != null) UiKit.WARN_ATTRS else UiKit.OK_ATTRS
        metaPanel.add(UiKit.chip("Decoder", decoded.decoderUsed, decoderAttrs))
        decoded.errorNote?.let { metaPanel.add(UiKit.chip("Note", it, UiKit.WARN_ATTRS)) }
        metaPanel.revalidate()
        metaPanel.repaint()

        decodedView.text = decoded.prettyJson
        rawView.text = decoded.rawUtf8
        hexView.text = decoded.hexDump
        keyView.text = key ?: "<null>"

        headersTableModel.rowCount = 0
        rec.headers.forEach { h ->
            val hex = h.value?.joinToString(" ") { String.format("%02X", it.toInt() and 0xFF) } ?: "<null>"
            headersTableModel.addRow(arrayOf(h.key, h.valueAsUtf8(), hex))
        }
        viewButtons[VIEW_KEY]?.text =
            if (rec.headers.isEmpty()) "Key & Headers" else "Key & Headers (${rec.headers.size})"

        val rootNode = if (decoded.treeRoot != null) {
            toSwingTreeNode(decoded.treeRoot)
        } else {
            DefaultMutableTreeNode("No structured Protobuf tree (${decoded.decoderUsed})")
        }
        protoTree.model = DefaultTreeModel(rootNode)
        for (i in 0 until minOf(protoTree.rowCount, 12)) {
            protoTree.expandRow(i)
        }

        copyValueLink.isEnabled = true
        copyKeyLink.isEnabled = key != null
        replayLink.isEnabled = true
    }

    private fun toSwingTreeNode(node: ProtoTreeNode): DefaultMutableTreeNode {
        val swingNode = DefaultMutableTreeNode(node.toString())
        node.children.forEach { child -> swingNode.add(toSwingTreeNode(child)) }
        return swingNode
    }

    // ------------------------------------------------------------------ actions on the selected message

    private fun copyText(text: String) {
        @Suppress("UsePropertyAccessSyntax")
        CopyPasteManager.getInstance().setContents(StringSelection(text))
    }

    private fun copyValue() {
        val idx = selectedIdx ?: return
        copyText(decodedList[idx].prettyJson)
    }

    private fun copyKey() {
        val idx = selectedIdx ?: return
        copyText(allRecords[idx].keyAsUtf8().orEmpty())
    }

    private fun inspectSelectedMessage() {
        val idx = selectedIdx ?: return
        val rec = allRecords[idx]
        showRecordDetail(idx)
        MessageDetailDialog(
            project,
            "${rec.topic} [${rec.partition}] @ ${rec.offset}",
            detailPanel
        ).show()
    }

    private fun replaySelectedMessage() {
        val idx = selectedIdx ?: return
        val rec = allRecords[idx]
        val payloadText = decodedList[idx].prettyJson.ifEmpty { rec.valueBytes?.toString(Charsets.UTF_8) ?: "" }
        onReplayRequested(rec.topic, rec.keyAsUtf8(), payloadText, rec.headers, selectedProtoType())
    }

    private companion object {
        const val AUTO_SCHEMA = "<Auto / Schemaless>"
        const val VIEW_KEY = "key"
        val WHITESPACE = Regex("\\s+")
    }
}
