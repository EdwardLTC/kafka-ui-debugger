package dev.edward.kafkadebugger.ui

import com.google.gson.GsonBuilder
import com.google.gson.JsonParser
import com.intellij.icons.AllIcons
import com.intellij.ide.setToolTipText
import com.intellij.openapi.actionSystem.AnActionEvent
import com.intellij.openapi.actionSystem.CustomShortcutSet
import com.intellij.openapi.actionSystem.KeyboardShortcut
import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.project.DumbAwareAction
import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.ComboBox
import com.intellij.openapi.util.text.HtmlChunk
import com.intellij.ui.ColoredListCellRenderer
import com.intellij.ui.JBColor
import com.intellij.ui.JBSplitter
import com.intellij.ui.ToolbarDecorator
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBTextField
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.JBUI
import dev.edward.kafkadebugger.kafka.KafkaClientService
import dev.edward.kafkadebugger.model.ClusterConfig
import dev.edward.kafkadebugger.model.MessageHeader
import dev.edward.kafkadebugger.model.TopicInfo
import dev.edward.kafkadebugger.proto.ProtoRegistryService
import java.awt.BorderLayout
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.event.InputEvent
import java.awt.event.KeyEvent
import javax.swing.JButton
import javax.swing.JList
import javax.swing.JPanel
import javax.swing.KeyStroke
import javax.swing.SwingUtilities
import javax.swing.table.DefaultTableModel

/**
 * Producer.
 *
 * Layout: wrapping "target" + "encoding" bar, a full-width JSON editor (IDE highlighting) with headers below it,
 * and a sticky footer with the status line and the Send button (Ctrl/Cmd+Enter works from the editor).
 */
class ProducerPanel(private val project: Project) : JPanel(BorderLayout()) {

    enum class PayloadFormat(val label: String) {
        UTF8_JSON("UTF-8 text / JSON"),
        PROTOBUF_FROM_JSON("Protobuf (from JSON)"),
        AVRO_FROM_JSON("Avro (from JSON)"),
        HEX_BYTES("Raw bytes (hex)")
    }

    private val protoRegistry = ProtoRegistryService.getInstance(project)
    private val gson = GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create()

    private var currentCluster: ClusterConfig? = null

    private val topicCombo = ComboBox<String>().apply {
        isEditable = true
        preferredSize = Dimension(JBUI.scale(230), preferredSize.height)
    }
    private val partitionField = JBTextField("Auto", 6).apply {
        setToolTipText(HtmlChunk.text("Partition number, or 'Auto' to let Kafka choose from the key"))
    }
    private val keyField = JBTextField("", 20).apply {
        emptyText.text = "optional"
    }
    private val formatCombo = ComboBox(PayloadFormat.entries.toTypedArray()).apply {
        renderer = object : ColoredListCellRenderer<PayloadFormat>() {
            override fun customizeCellRenderer(
                list: JList<out PayloadFormat>, value: PayloadFormat?, index: Int, selected: Boolean, hasFocus: Boolean
            ) {
                if (value != null) append(value.label)
            }
        }
    }
    private val protoTypeCombo = ComboBox<String>().apply {
        preferredSize = Dimension(JBUI.scale(260), preferredSize.height)
    }
    private val confluentSchemaIdField = JBTextField("", 6).apply {
        emptyText.text = "none"
        setToolTipText(HtmlChunk.text("Optional Confluent Schema Registry ID (leave empty for raw protobuf)"))
    }

    private val headersModel = DefaultTableModel(arrayOf("Header", "Value"), 0)
    private val headersTable = JBTable(headersModel).apply {
        rowHeight = JBUI.scale(22)
        emptyText.text = "No headers"
    }

    private val payloadView = CodeView(project, editable = true, extension = "json").apply {
        text = "{\n  \"id\": \"123\",\n  \"status\": \"CREATED\"\n}"
    }
    private val sendButton = JButton("Send", AllIcons.Actions.Execute).apply {
        setToolTipText(HtmlChunk.text("Send message (Ctrl/Cmd+Enter in the payload editor)"))
    }
    private val generateLink = UiKit.link("Generate example") { generateExample() }
    private val formatLink = UiKit.link("Format JSON") { formatJson() }
    private val statusLabel = JBLabel("Ready to produce.").apply { foreground = JBColor.GRAY }

    init {
        refreshProtoTypesCombo()
        buildLayout()
        wireListeners()
        updateProtoFieldState()
    }

    private fun buildLayout() {
        val gap = JBUI.scale(10)

        val targetBar = JPanel(WrapLayout(FlowLayout.LEFT, gap, JBUI.scale(4))).apply {
            add(UiKit.labeled("Topic", topicCombo))
            add(UiKit.labeled("Partition", partitionField))
            add(UiKit.labeled("Key", keyField))
        }
        val encodingBar = JPanel(WrapLayout(FlowLayout.LEFT, gap, JBUI.scale(4))).apply {
            add(UiKit.labeled("Format", formatCombo))
            add(UiKit.labeled("Schema", protoTypeCombo))
            add(UiKit.labeled("Confluent ID", confluentSchemaIdField))
            add(generateLink)
            add(formatLink)
        }
        val topPanel = JPanel(BorderLayout()).apply {
            border = UiKit.compound(UiKit.bottomBorder(), JBUI.Borders.empty(2, 4))
            add(targetBar, BorderLayout.NORTH)
            add(encodingBar, BorderLayout.CENTER)
        }

        val payloadPanel = JPanel(BorderLayout()).apply {
            add(UiKit.sectionTitle("Payload"), BorderLayout.NORTH)
            add(payloadView, BorderLayout.CENTER)
        }

        val headersPanel = JPanel(BorderLayout()).apply {
            add(UiKit.sectionTitle("Headers"), BorderLayout.NORTH)
            add(
                ToolbarDecorator.createDecorator(headersTable)
                    .setAddAction { headersModel.addRow(arrayOf("", "")) }
                    .setRemoveAction {
                        if (headersTable.isEditing) headersTable.cellEditor?.stopCellEditing()
                        val row = headersTable.selectedRow
                        if (row >= 0) headersModel.removeRow(row)
                    }
                    .disableUpDownActions()
                    .createPanel(),
                BorderLayout.CENTER
            )
        }

        // Headers sit below the payload (full width) so the editor is never squeezed by a side column.
        val splitter = JBSplitter(true, 0.72f).apply {
            setHonorComponentsMinimumSize(false)
            firstComponent = payloadPanel
            secondComponent = headersPanel
        }

        val footer = JPanel(BorderLayout(JBUI.scale(8), 0)).apply {
            border = UiKit.compound(UiKit.topBorder(), JBUI.Borders.empty(4, 8))
            add(statusLabel, BorderLayout.CENTER)
            add(sendButton, BorderLayout.EAST)
        }

        add(topPanel, BorderLayout.NORTH)
        add(splitter, BorderLayout.CENTER)
        add(footer, BorderLayout.SOUTH)
    }

    private fun wireListeners() {
        formatCombo.addActionListener { updateProtoFieldState() }
        protoTypeCombo.addActionListener { autoSuggestFormat() }
        sendButton.addActionListener { send() }

        object : DumbAwareAction() {
            override fun actionPerformed(e: AnActionEvent) = send()
        }.registerCustomShortcutSet(
            CustomShortcutSet(
                KeyboardShortcut(KeyStroke.getKeyStroke(KeyEvent.VK_ENTER, InputEvent.CTRL_DOWN_MASK), null),
                KeyboardShortcut(KeyStroke.getKeyStroke(KeyEvent.VK_ENTER, InputEvent.META_DOWN_MASK), null)
            ),
            payloadView.editorField
        )
    }

    private fun setStatus(text: String, kind: Kind = Kind.INFO) {
        statusLabel.foreground = when (kind) {
            Kind.INFO -> JBColor.GRAY
            Kind.OK -> UiKit.OK_COLOR
            Kind.ERROR -> UiKit.ERROR_COLOR
        }
        statusLabel.text = text
        statusLabel.setToolTipText(HtmlChunk.text(text))
    }

    private enum class Kind { INFO, OK, ERROR }

    private fun formatJson() {
        try {
            val parsed = JsonParser.parseString(payloadView.text)
            payloadView.text = gson.toJson(parsed)
            setStatus("JSON formatted.")
        } catch (e: Exception) {
            setStatus("Invalid JSON: ${e.message}", Kind.ERROR)
        }
    }

    private fun autoSuggestFormat() {
        val selected = protoTypeCombo.selectedItem?.toString() ?: return
        val curFmt = formatCombo.selectedItem
        if (curFmt == PayloadFormat.UTF8_JSON || curFmt == PayloadFormat.HEX_BYTES) {
            formatCombo.selectedItem = if (protoRegistry.isAvroType(selected)) {
                PayloadFormat.AVRO_FROM_JSON
            } else {
                PayloadFormat.PROTOBUF_FROM_JSON
            }
        }
        updateProtoFieldState()
    }

    private fun generateExample() {
        val msgType = protoTypeCombo.selectedItem?.toString()
        if (msgType.isNullOrBlank()) {
            setStatus("Select a Schema first to generate an example.", Kind.ERROR)
            return
        }
        val result = protoRegistry.generateExample(msgType)
        if (result == null) {
            setStatus("No schema loaded for '$msgType'. Check the Schemas settings.", Kind.ERROR)
            return
        }
        val (key, json) = result
        keyField.text = key
        payloadView.text = json
        setStatus("Example generated from schema: $msgType")
    }

    private fun updateProtoFieldState() {
        val fmt = formatCombo.selectedItem
        val isSchema = fmt == PayloadFormat.PROTOBUF_FROM_JSON || fmt == PayloadFormat.AVRO_FROM_JSON
        protoTypeCombo.isEnabled = isSchema
        confluentSchemaIdField.isEnabled = isSchema
        generateLink.isEnabled = isSchema
        formatLink.isEnabled = fmt != PayloadFormat.HEX_BYTES
        payloadView.setFileType(if (fmt == PayloadFormat.HEX_BYTES) "txt" else "json")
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

    fun selectTopic(topicName: String) {
        topicCombo.selectedItem = topicName
    }

    fun refreshProtoTypesCombo() {
        val prev = protoTypeCombo.selectedItem?.toString()
        protoTypeCombo.removeAllItems()
        protoRegistry.getAvailableMessageTypes().forEach { protoTypeCombo.addItem(it) }
        if (prev != null) protoTypeCombo.selectedItem = prev
    }

    fun preFillFromReplay(
        topic: String,
        key: String?,
        payload: String,
        headers: List<MessageHeader>,
        protoType: String?
    ) {
        topicCombo.selectedItem = topic
        keyField.text = key ?: ""
        payloadView.text = payload
        headersModel.rowCount = 0
        headers.forEach { h ->
            headersModel.addRow(arrayOf(h.key, h.valueAsUtf8()))
        }
        if (protoType != null) {
            formatCombo.selectedItem = if (protoRegistry.isAvroType(protoType)) {
                PayloadFormat.AVRO_FROM_JSON
            } else {
                PayloadFormat.PROTOBUF_FROM_JSON
            }
            protoTypeCombo.selectedItem = protoType
        } else {
            formatCombo.selectedItem = PayloadFormat.UTF8_JSON
        }
        updateProtoFieldState()
        setStatus("Loaded message from the Message Debugger for replay.")
    }

    // ------------------------------------------------------------------ send

    private fun send() {
        val cluster = currentCluster
        if (cluster == null) {
            setStatus("No cluster selected.", Kind.ERROR)
            return
        }
        val topic = topicCombo.selectedItem?.toString()?.trim()
        if (topic.isNullOrBlank()) {
            setStatus("Topic is required.", Kind.ERROR)
            return
        }

        if (headersTable.isEditing) headersTable.cellEditor?.stopCellEditing()

        val partitionText = partitionField.text.trim()
        val partition: Int? = if (partitionText.equals("Auto", ignoreCase = true) || partitionText.isEmpty()) {
            null
        } else {
            partitionText.toIntOrNull() ?: run {
                setStatus("Partition must be a number or 'Auto'.", Kind.ERROR)
                return
            }
        }

        val keyBytes = keyField.text.let { if (it.isEmpty()) null else it.toByteArray(Charsets.UTF_8) }
        val headers = mutableListOf<MessageHeader>()
        for (i in 0 until headersModel.rowCount) {
            val hk = headersModel.getValueAt(i, 0)?.toString()?.trim() ?: ""
            val hv = headersModel.getValueAt(i, 1)?.toString() ?: ""
            if (hk.isNotEmpty()) {
                headers.add(MessageHeader(hk, hv.toByteArray(Charsets.UTF_8)))
            }
        }

        val payloadText = payloadView.text
        val valueBytes: ByteArray = try {
            when (formatCombo.selectedItem as PayloadFormat) {
                PayloadFormat.UTF8_JSON -> payloadText.toByteArray(Charsets.UTF_8)
                PayloadFormat.HEX_BYTES -> parseHex(payloadText)
                PayloadFormat.PROTOBUF_FROM_JSON, PayloadFormat.AVRO_FROM_JSON -> {
                    val msgType = protoTypeCombo.selectedItem?.toString()
                        ?: throw IllegalArgumentException("Select a Protobuf / Avro schema type")
                    val schemaId = confluentSchemaIdField.text.trim().toIntOrNull()
                    protoRegistry.encodeJsonToSchema(payloadText, msgType, schemaId)
                }
            }
        } catch (e: Exception) {
            setStatus("Encode error: ${e.message}", Kind.ERROR)
            return
        }

        sendButton.isEnabled = false
        setStatus("Sending...")

        ApplicationManager.getApplication().executeOnPooledThread {
            try {
                val res = KafkaClientService.produceMessage(
                    cluster = cluster,
                    topic = topic,
                    partition = partition,
                    keyBytes = keyBytes,
                    valueBytes = valueBytes,
                    headers = headers
                )
                SwingUtilities.invokeLater {
                    sendButton.isEnabled = true
                    setStatus(
                        "Sent ${UiKit.formatBytes(valueBytes.size)} to ${res.topic} [partition ${res.partition}] at offset ${res.offset}",
                        Kind.OK
                    )
                }
            } catch (e: Exception) {
                SwingUtilities.invokeLater {
                    sendButton.isEnabled = true
                    setStatus("Send failed: ${e.cause?.message ?: e.message}", Kind.ERROR)
                }
            }
        }
    }

    private fun parseHex(hex: String): ByteArray {
        val clean = hex.replace(Regex("\\s+"), "").removePrefix("0x")
        require(clean.length % 2 == 0) { "Hex string must have even length" }
        return ByteArray(clean.length / 2) { i ->
            clean.substring(i * 2, i * 2 + 2).toInt(16).toByte()
        }
    }
}
