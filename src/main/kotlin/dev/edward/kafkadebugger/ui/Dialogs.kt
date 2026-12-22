package dev.edward.kafkadebugger.ui

import com.intellij.openapi.project.Project
import com.intellij.openapi.ui.ComboBox
import com.intellij.openapi.ui.DialogWrapper
import com.intellij.openapi.ui.ValidationInfo
import com.intellij.ui.ToolbarDecorator
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBRadioButton
import com.intellij.ui.components.JBTextField
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.FormBuilder
import com.intellij.util.ui.JBUI
import java.awt.BorderLayout
import java.awt.Dimension
import java.awt.GridLayout
import javax.swing.ButtonGroup
import javax.swing.JComponent
import javax.swing.JPanel
import javax.swing.table.DefaultTableModel

/** One dialog instead of three chained input prompts. */
class CreateTopicDialog(project: Project) : DialogWrapper(project) {

    private val nameField = JBTextField()
    private val partitionsField = JBTextField("3")
    private val replicationField = JBTextField("1")

    init {
        title = "Create Kafka Topic"
        init()
    }

    val topicName: String get() = nameField.text.trim()
    val partitions: Int get() = partitionsField.text.trim().toIntOrNull() ?: 1
    val replicationFactor: Short get() = replicationField.text.trim().toShortOrNull() ?: 1

    override fun getPreferredFocusedComponent(): JComponent = nameField

    override fun createCenterPanel(): JComponent {
        val form = FormBuilder.createFormBuilder()
            .addLabeledComponent("Topic name:", nameField, 1, false)
            .addLabeledComponent("Partitions:", partitionsField, 1, false)
            .addLabeledComponent("Replication factor:", replicationField, 1, false)
            .panel
        return JPanel(BorderLayout()).apply {
            border = JBUI.Borders.empty(4)
            preferredSize = Dimension(JBUI.scale(380), JBUI.scale(130))
            add(form, BorderLayout.NORTH)
        }
    }

    override fun doValidate(): ValidationInfo? {
        if (topicName.isEmpty()) return ValidationInfo("Topic name is required", nameField)
        if (!topicName.matches(Regex("[A-Za-z0-9._-]+"))) {
            return ValidationInfo("Only letters, digits, '.', '_' and '-' are allowed", nameField)
        }
        val p = partitionsField.text.trim().toIntOrNull()
        if (p == null || p < 1) return ValidationInfo("Partitions must be a positive number", partitionsField)
        val r = replicationField.text.trim().toShortOrNull()
        if (r == null || r < 1) return ValidationInfo("Replication factor must be a positive number", replicationField)
        return null
    }
}

/** Topic + target (earliest / latest) in one dialog, with the "no active consumers" warning visible. */
class ResetOffsetsDialog(
    project: Project,
    private val groupId: String,
    topics: List<String>
) : DialogWrapper(project) {

    private val topicCombo = ComboBox(topics.toTypedArray())
    private val earliestRadio = JBRadioButton("Earliest (replay everything)")
    private val latestRadio = JBRadioButton("Latest (skip backlog)", true)

    init {
        title = "Reset Offsets"
        ButtonGroup().apply {
            add(earliestRadio)
            add(latestRadio)
        }
        init()
    }

    val selectedTopic: String get() = topicCombo.selectedItem?.toString().orEmpty()
    val toLatest: Boolean get() = latestRadio.isSelected

    override fun createCenterPanel(): JComponent {
        val warn = JBLabel("The group must have no active consumers, otherwise the broker rejects the reset.").apply {
            foreground = UiKit.WARN_COLOR
        }
        val form = FormBuilder.createFormBuilder()
            .addComponent(JBLabel("Consumer group: $groupId"))
            .addLabeledComponent("Topic:", topicCombo, 1, false)
            .addComponent(earliestRadio)
            .addComponent(latestRadio)
            .addVerticalGap(6)
            .addComponent(warn)
            .panel
        return JPanel(BorderLayout()).apply {
            border = JBUI.Borders.empty(4)
            preferredSize = Dimension(JBUI.scale(460), JBUI.scale(190))
            add(form, BorderLayout.NORTH)
        }
    }

    override fun doValidate(): ValidationInfo? =
        if (selectedTopic.isBlank()) ValidationInfo("Select a topic", topicCombo) else null
}

/** Full inspector for one Kafka message. */
class MessageDetailDialog(
    project: Project,
    dialogTitle: String,
    private val content: JComponent
) : DialogWrapper(project) {

    init {
        title = dialogTitle
        init()
    }

    override fun createCenterPanel(): JComponent = JPanel(BorderLayout()).apply {
        preferredSize = Dimension(JBUI.scale(1000), JBUI.scale(700))
        add(content, BorderLayout.CENTER)
    }

    override fun getDimensionServiceKey(): String = "dev.edward.kafkadebugger.MessageDetailDialog"
}

/** Message metadata and editable headers for a message being produced. */
class ProducerMessageDetailsDialog(
    project: Project,
    private val messageInfo: List<Pair<String, String>>,
    initialHeaders: List<Pair<String, String>>
) : DialogWrapper(project) {

    private val headersModel = DefaultTableModel(arrayOf("Header", "Value (UTF-8)"), 0)
    private val headersTable = JBTable(headersModel).apply {
        rowHeight = JBUI.scale(22)
        emptyText.text = "No headers"
    }

    val headers: List<Pair<String, String>>
        get() = (0 until headersModel.rowCount).map { row ->
            headersModel.getValueAt(row, 0)?.toString().orEmpty() to
                    headersModel.getValueAt(row, 1)?.toString().orEmpty()
        }

    init {
        initialHeaders.forEach { (key, value) -> headersModel.addRow(arrayOf(key, value)) }
        title = "Message Details"
        init()
    }

    override fun getPreferredFocusedComponent(): JComponent = headersTable

    override fun doOKAction() {
        if (headersTable.isEditing) headersTable.cellEditor?.stopCellEditing()
        super.doOKAction()
    }

    override fun createCenterPanel(): JComponent {
        val infoPanel = JPanel(GridLayout(0, 2, JBUI.scale(12), JBUI.scale(4))).apply {
            messageInfo.forEach { (label, value) ->
                add(JBLabel("$label:"))
                add(JBLabel(value))
            }
        }
        val headersPanel = JPanel(BorderLayout()).apply {
            add(UiKit.sectionTitle("Headers"), BorderLayout.NORTH)
            add(
                ToolbarDecorator.createDecorator(headersTable)
                    .setAddAction { headersModel.addRow(arrayOf("", "")) }
                    .setRemoveAction {
                        val row = headersTable.selectedRow
                        if (row >= 0) headersModel.removeRow(headersTable.convertRowIndexToModel(row))
                    }
                    .disableUpDownActions()
                    .createPanel(),
                BorderLayout.CENTER
            )
        }
        return JPanel(BorderLayout(0, JBUI.scale(8))).apply {
            border = JBUI.Borders.empty(4)
            preferredSize = Dimension(JBUI.scale(620), JBUI.scale(420))
            add(infoPanel, BorderLayout.NORTH)
            add(headersPanel, BorderLayout.CENTER)
        }
    }
}
