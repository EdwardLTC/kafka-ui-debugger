package dev.edward.kafkadebugger.ui

import com.intellij.openapi.fileChooser.FileChooserDescriptor
import com.intellij.ui.ToolbarDecorator
import java.io.File
import com.intellij.openapi.fileChooser.FileChooser
import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.DialogWrapper
import com.intellij.ui.JBColor
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.JBUI
import dev.edward.kafkadebugger.model.ProtoSourceConfig
import dev.edward.kafkadebugger.model.ProtoSourceType
import dev.edward.kafkadebugger.model.TopicProtoMapping
import dev.edward.kafkadebugger.proto.ProtoRegistryService
import dev.edward.kafkadebugger.state.KafkaDebuggerSettingsState
import java.awt.BorderLayout
import java.awt.Dimension
import java.awt.FlowLayout
import javax.swing.*
import javax.swing.table.DefaultTableModel

class ProtoSettingsDialog(private val project: Project) : DialogWrapper(project) {

    private val settings = KafkaDebuggerSettingsState.getInstance(project).state
    private val protoRegistry = ProtoRegistryService.getInstance(project)

    private val sourcesModel = object : DefaultTableModel(arrayOf("Type", "Path"), 0) {
        override fun isCellEditable(row: Int, column: Int) = false
    }
    private val sourcesTable = JBTable(sourcesModel).apply {
        columnModel.getColumn(0).apply { preferredWidth = 160; maxWidth = 240 }
        emptyText.text = "No schema sources yet"
    }

    private val mappingsModel = object : DefaultTableModel(
        arrayOf("Topic Pattern (exact or *)", "Protobuf Message Full Name", "Strip Confluent Header"), 0
    ) {
        override fun getColumnClass(columnIndex: Int): Class<*> =
            if (columnIndex == 2) Boolean::class.javaObjectType else String::class.java
    }
    private val mappingsTable = JBTable(mappingsModel)

    private val statusLabel = JBLabel(" ")

    init {
        title = "Protobuf & Avro Schemas & Topic Mappings"
        loadFromState()
        init()
    }

    private fun loadFromState() {
        sourcesModel.rowCount = 0
        settings.protoSources.forEach { src ->
            sourcesModel.addRow(arrayOf(src.type.displayName, src.path))
        }
        mappingsModel.rowCount = 0
        settings.topicProtoMappings.forEach { m ->
            mappingsModel.addRow(arrayOf<Any?>(m.topicPattern, m.messageFullName, m.stripConfluentHeader))
        }
        val count = protoRegistry.getAvailableMessageTypes().size
        statusLabel.text = "Loaded $count Protobuf message types."
    }

    override fun createCenterPanel(): JComponent {
        // One "Add" action handles folders and files, and several of them at once. The source type is detected.
        val sourcesDecorated = ToolbarDecorator.createDecorator(sourcesTable)
            .setAddAction { addSources() }
            .setAddActionName("Add folders / files...")
            .setRemoveAction {
                val rows = sourcesTable.selectedRows.sortedDescending()
                rows.forEach { sourcesModel.removeRow(it) }
                reloadSchemasNow()
            }
            .disableUpDownActions()
            .createPanel()

        val reloadLink = UiKit.link("Reload schemas") { reloadSchemasNow() }
        val sourcesPanel = JPanel(BorderLayout(0, 4)).apply {
            border = BorderFactory.createTitledBorder("1. Schema sources")
            add(JBLabel("Add .proto folders, .avsc folders / files and .desc / .pb descriptor sets. The type is detected automatically.").apply {
                foreground = JBColor.GRAY
            }, BorderLayout.NORTH)
            add(sourcesDecorated.apply { preferredSize = Dimension(680, 150) }, BorderLayout.CENTER)
            add(reloadLink, BorderLayout.SOUTH)
        }

        val mappingsPanel = JPanel(BorderLayout(0, 4)).apply {
            border = BorderFactory.createTitledBorder("2. Topic -> message type mapping")
            add(
                ToolbarDecorator.createDecorator(mappingsTable)
                    .setAddAction {
                        val types = protoRegistry.getAvailableMessageTypes()
                        val defaultType = types.firstOrNull() ?: "com.example.MyMessage"
                        mappingsModel.addRow(arrayOf<Any?>("my-topic*", defaultType, false))
                    }
                    .setRemoveAction {
                        if (mappingsTable.isEditing) mappingsTable.cellEditor?.stopCellEditing()
                        mappingsTable.selectedRows.sortedDescending().forEach { mappingsModel.removeRow(it) }
                    }
                    .disableUpDownActions()
                    .createPanel().apply { preferredSize = Dimension(680, 170) },
                BorderLayout.CENTER
            )
        }

        return JPanel(BorderLayout(0, 8)).apply {
            border = JBUI.Borders.empty(4)
            preferredSize = Dimension(720, 450)
            add(sourcesPanel, BorderLayout.NORTH)
            add(mappingsPanel, BorderLayout.CENTER)
            add(statusLabel, BorderLayout.SOUTH)
        }
    }

    private fun addSources() {
        val desc = FileChooserDescriptor(true, true, false, false, false, true).apply {
            title = "Add Schema Sources"
            description = "Select .proto / .avsc folders and .avsc / .desc / .pb files (multiple allowed)"
        }
        FileChooser.chooseFiles(desc, project, null) { files ->
            val warnings = mutableListOf<String>()
            files.forEach { vf -> detectSources(File(vf.path), warnings).forEach { addSourceRow(it.first, it.second) } }
            reloadSchemasNow()
            if (warnings.isNotEmpty()) {
                statusLabel.foreground = UiKit.WARN_COLOR
                statusLabel.text = warnings.first()
            }
        }
    }

    private fun addSourceRow(type: ProtoSourceType, path: String) {
        for (i in 0 until sourcesModel.rowCount) {
            if (sourcesModel.getValueAt(i, 0) == type.displayName && sourcesModel.getValueAt(i, 1) == path) return
        }
        sourcesModel.addRow(arrayOf(type.displayName, path))
    }

    /** Folder -> PROTO_DIR and/or AVRO_DIR depending on what it contains; file -> by extension. */
    private fun detectSources(f: File, warnings: MutableList<String>): List<Pair<ProtoSourceType, String>> {
        if (f.isDirectory) {
            var hasProto = false
            var hasAvsc = false
            f.walkTopDown().maxDepth(10).take(20000).forEach { c ->
                if (c.isFile) {
                    val n = c.name.lowercase()
                    if (n.endsWith(".proto")) hasProto = true
                    if (n.endsWith(".avsc")) hasAvsc = true
                }
            }
            val result = mutableListOf<Pair<ProtoSourceType, String>>()
            if (hasProto) result.add(ProtoSourceType.PROTO_DIR to f.path)
            if (hasAvsc) result.add(ProtoSourceType.AVRO_DIR to f.path)
            if (result.isEmpty()) warnings.add("No .proto or .avsc files found in ${f.name}")
            return result
        }
        val n = f.name.lowercase()
        return when {
            n.endsWith(".avsc") -> listOf(ProtoSourceType.AVRO_FILE to f.path)
            // A single .proto is resolved relative to its folder, so register that folder as the root.
            n.endsWith(".proto") -> listOf(ProtoSourceType.PROTO_DIR to (f.parent ?: f.path))
            else -> listOf(ProtoSourceType.DESCRIPTOR_SET to f.path)
        }
    }

    private fun collectSourcesFromTable(): List<ProtoSourceConfig> {
        val list = mutableListOf<ProtoSourceConfig>()
        for (i in 0 until sourcesModel.rowCount) {
            val typeStr = sourcesModel.getValueAt(i, 0).toString()
            val path = sourcesModel.getValueAt(i, 1).toString()
            val type = ProtoSourceType.entries.firstOrNull { it.displayName == typeStr }
                ?: ProtoSourceType.PROTO_DIR
            list.add(ProtoSourceConfig(path = path, type = type))
        }
        return list
    }

    private fun reloadSchemasNow() {
        val sources = collectSourcesFromTable()
        val errors = protoRegistry.reload(sources)
        val count = protoRegistry.getAvailableMessageTypes().size
        if (errors.isEmpty()) {
            statusLabel.foreground = JBColor.foreground()
            statusLabel.text = "Loaded $count Protobuf message types successfully."
        } else {
            statusLabel.foreground = JBColor.RED
            statusLabel.text = "Loaded $count types with errors: ${errors.first()}"
        }
    }

    override fun doOKAction() {
        if (mappingsTable.isEditing) {
            mappingsTable.cellEditor?.stopCellEditing()
        }
        settings.protoSources.clear()
        settings.protoSources.addAll(collectSourcesFromTable())

        settings.topicProtoMappings.clear()
        for (i in 0 until mappingsModel.rowCount) {
            val pattern = mappingsModel.getValueAt(i, 0)?.toString()?.trim() ?: ""
            val msgName = mappingsModel.getValueAt(i, 1)?.toString()?.trim() ?: ""
            val strip = mappingsModel.getValueAt(i, 2) as? Boolean ?: false
            if (pattern.isNotBlank() && msgName.isNotBlank()) {
                settings.topicProtoMappings.add(TopicProtoMapping(pattern, msgName, strip))
            }
        }
        protoRegistry.reload(settings.protoSources)
        super.doOKAction()
    }
}
