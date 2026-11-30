package dev.edward.kafkadebugger.ui

import com.intellij.openapi.actionSystem.ActionManager
import com.intellij.openapi.actionSystem.ActionToolbar
import com.intellij.openapi.actionSystem.AnAction
import com.intellij.openapi.actionSystem.DefaultActionGroup
import com.intellij.openapi.editor.EditorFactory
import com.intellij.openapi.editor.ex.EditorEx
import com.intellij.openapi.fileTypes.FileType
import com.intellij.openapi.fileTypes.FileTypeManager
import com.intellij.openapi.fileTypes.FileTypes
import com.intellij.openapi.project.Project
import com.intellij.ui.ColoredTableCellRenderer
import com.intellij.ui.EditorTextField
import com.intellij.ui.JBColor
import com.intellij.ui.SimpleColoredComponent
import com.intellij.ui.SimpleTextAttributes
import com.intellij.ui.components.JBLabel
import com.intellij.util.ui.JBUI
import java.awt.BorderLayout
import java.awt.Color
import java.awt.Container
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.Font
import java.awt.event.MouseAdapter
import java.awt.event.MouseEvent
import javax.swing.JComponent
import javax.swing.JMenuItem
import javax.swing.JPanel
import javax.swing.JPopupMenu
import javax.swing.JScrollPane
import javax.swing.JTable
import javax.swing.SwingConstants
import javax.swing.SwingUtilities

/**
 * Shared UI building blocks for the Kafka Debugger tool window.
 */
object UiKit {

    val OK_COLOR: Color = JBColor(Color(0x2E7D32), Color(0x62B543))
    val WARN_COLOR: Color = JBColor(Color(0xB26A00), Color(0xE0A030))
    val ERROR_COLOR: Color = JBColor(Color(0xC62828), Color(0xE06C75))

    val OK_ATTRS = SimpleTextAttributes(SimpleTextAttributes.STYLE_PLAIN, OK_COLOR)
    val WARN_ATTRS = SimpleTextAttributes(SimpleTextAttributes.STYLE_PLAIN, WARN_COLOR)
    val ERROR_ATTRS = SimpleTextAttributes(SimpleTextAttributes.STYLE_BOLD, ERROR_COLOR)
    val ITALIC_GRAY_ATTRS = SimpleTextAttributes(SimpleTextAttributes.STYLE_ITALIC, JBColor.GRAY)

    fun formatBytes(n: Int): String = when {
        n < 1024 -> "$n B"
        n < 1024 * 1024 -> String.format("%.1f KB", n / 1024.0)
        else -> String.format("%.1f MB", n / (1024.0 * 1024.0))
    }

    fun formatCount(n: Long): String = String.format("%,d", n)

    fun fileTypeFor(ext: String): FileType {
        val ft = FileTypeManager.getInstance().getFileTypeByExtension(ext)
        return if (ft == FileTypes.UNKNOWN) FileTypes.PLAIN_TEXT else ft
    }

    /** Small gray caption placed in front of a component, so controls stay self-explanatory without taking a full row. */
    fun labeled(caption: String, component: JComponent): JPanel =
        JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(4), 0)).apply {
            isOpaque = false
            add(JBLabel(caption).apply { foreground = JBColor.GRAY })
            add(component)
        }

    fun sectionTitle(text: String): JBLabel = JBLabel(text).apply {
        font = font.deriveFont(Font.BOLD)
        border = JBUI.Borders.empty(4, 8)
    }

    /** "caption value" pair rendered as one inline chip. */
    fun chip(caption: String, value: String, valueAttrs: SimpleTextAttributes = SimpleTextAttributes.REGULAR_ATTRIBUTES): SimpleColoredComponent =
        SimpleColoredComponent().apply {
            isOpaque = false
            append("$caption ", SimpleTextAttributes.GRAYED_ATTRIBUTES)
            append(value, valueAttrs)
        }

    fun iconToolbar(place: String, target: JComponent, vararg actions: AnAction): JComponent {
        val group = DefaultActionGroup()
        actions.forEach { group.add(it) }
        val toolbar: ActionToolbar = ActionManager.getInstance().createActionToolbar(place, group, true)
        toolbar.targetComponent = target
        toolbar.component.border = JBUI.Borders.empty()
        return toolbar.component
    }

    fun separatorAction(): AnAction = com.intellij.openapi.actionSystem.Separator.getInstance()

    /** Installs a right-click menu. [items] is evaluated each time so it can reflect the clicked row. */
    fun installPopup(component: JComponent, onBeforeShow: (MouseEvent) -> Unit = {}, items: () -> List<Pair<String, () -> Unit>?>) {
        component.addMouseListener(object : MouseAdapter() {
            override fun mousePressed(e: MouseEvent) = maybeShow(e)
            override fun mouseReleased(e: MouseEvent) = maybeShow(e)
            private fun maybeShow(e: MouseEvent) {
                if (!e.isPopupTrigger) return
                onBeforeShow(e)
                val entries = items()
                if (entries.isEmpty()) return
                val menu = JPopupMenu()
                entries.forEach { entry ->
                    if (entry == null) {
                        menu.addSeparator()
                    } else {
                        menu.add(JMenuItem(entry.first).apply { addActionListener { entry.second() } })
                    }
                }
                menu.show(e.component, e.x, e.y)
            }
        })
    }

    fun statusDot(color: Color): String = "●"

    fun noBorderScroll(view: JComponent): JScrollPane = com.intellij.ui.components.JBScrollPane(view).apply {
        border = JBUI.Borders.empty()
    }

    fun compound(outer: javax.swing.border.Border, inner: javax.swing.border.Border): javax.swing.border.Border =
        javax.swing.BorderFactory.createCompoundBorder(outer, inner)

    fun link(text: String, onClick: () -> Unit): com.intellij.ui.components.ActionLink =
        com.intellij.ui.components.ActionLink(text).apply { addActionListener { onClick() } }

    fun topBorder(): javax.swing.border.Border = javax.swing.BorderFactory.createMatteBorder(1, 0, 0, 0, JBColor.border())
    fun bottomBorder(): javax.swing.border.Border = javax.swing.BorderFactory.createMatteBorder(0, 0, 1, 0, JBColor.border())
}

/**
 * FlowLayout that wraps onto extra rows when the container gets narrow, and reports the
 * correct preferred height. Use it for toolbars so no control is ever clipped.
 */
class WrapLayout(align: Int = LEFT, hGap: Int = 6, vGap: Int = 4) : FlowLayout(align, hGap, vGap) {

    override fun preferredLayoutSize(target: Container): Dimension = layoutSize(target, true)

    override fun minimumLayoutSize(target: Container): Dimension {
        val min = layoutSize(target, false)
        min.width -= hgap + 1
        return min
    }

    private fun layoutSize(target: Container, preferred: Boolean): Dimension {
        synchronized(target.treeLock) {
            var container: Container = target
            while (container.size.width == 0 && container.parent != null) {
                container = container.parent
            }
            var targetWidth = container.size.width
            if (targetWidth == 0) targetWidth = Int.MAX_VALUE

            val insets = target.insets
            val horizontalInsetsAndGap = insets.left + insets.right + hgap * 2
            val maxWidth = targetWidth - horizontalInsetsAndGap

            val dim = Dimension(0, 0)
            var rowWidth = 0
            var rowHeight = 0

            for (i in 0 until target.componentCount) {
                val c = target.getComponent(i)
                if (!c.isVisible) continue
                val d = if (preferred) c.preferredSize else c.minimumSize
                if (rowWidth + d.width > maxWidth && rowWidth > 0) {
                    addRow(dim, rowWidth, rowHeight)
                    rowWidth = 0
                    rowHeight = 0
                }
                if (rowWidth != 0) rowWidth += hgap
                rowWidth += d.width
                rowHeight = maxOf(rowHeight, d.height)
            }
            addRow(dim, rowWidth, rowHeight)

            dim.width += horizontalInsetsAndGap
            dim.height += insets.top + insets.bottom + vgap * 2

            val scroll = SwingUtilities.getAncestorOfClass(JScrollPane::class.java, target)
            if (scroll != null && target.isValid) dim.width -= hgap + 1
            return dim
        }
    }

    private fun addRow(dim: Dimension, rowWidth: Int, rowHeight: Int) {
        dim.width = maxOf(dim.width, rowWidth)
        if (dim.height > 0) dim.height += vgap
        dim.height += rowHeight
    }
}

/**
 * IDE-native code viewer/editor (syntax highlighting, folding, line numbers, soft-wrap) built on EditorTextField.
 * The JSON file type is resolved dynamically so there is no hard dependency on the JSON plugin.
 */
class CodeView(
    project: Project,
    private val editable: Boolean,
    extension: String = "json",
    lineNumbers: Boolean = true
) : JPanel(BorderLayout()) {

    private val document = EditorFactory.getInstance().createDocument("")
    private var softWrap = false

    val editorField: EditorTextField = EditorTextField(document, project, UiKit.fileTypeFor(extension), !editable, false).apply {
        setFontInheritedFromLAF(false)
        addSettingsProvider { editor: EditorEx ->
            editor.settings.isLineNumbersShown = lineNumbers
            editor.settings.isFoldingOutlineShown = true
            editor.settings.isUseSoftWraps = softWrap
            editor.settings.isCaretRowShown = false
            editor.setHorizontalScrollbarVisible(true)
            editor.setVerticalScrollbarVisible(true)
        }
    }

    init {
        add(editorField, BorderLayout.CENTER)
    }

    var text: String
        get() = editorField.text
        set(value) {
            editorField.text = value
            if (!editable) scrollToTop()
        }

    fun setFileType(extension: String) {
        editorField.setFileType(UiKit.fileTypeFor(extension))
    }

    fun setSoftWrap(enabled: Boolean) {
        softWrap = enabled
        editorField.editor?.settings?.isUseSoftWraps = enabled
    }

    fun isSoftWrap(): Boolean = softWrap

    private fun scrollToTop() {
        val ed = editorField.editor ?: return
        ed.caretModel.moveToOffset(0)
        ed.scrollingModel.scrollVertically(0)
        ed.scrollingModel.scrollHorizontally(0)
    }
}

/**
 * Table cell renderer driven by a lambda: returns the text + attributes to show for a value.
 */
class CellRenderer(
    private val align: Int = SwingConstants.LEFT,
    private val render: (Any?) -> Pair<String, SimpleTextAttributes>
) : ColoredTableCellRenderer() {

    override fun customizeCellRenderer(
        table: JTable,
        value: Any?,
        selected: Boolean,
        hasFocus: Boolean,
        row: Int,
        column: Int
    ) {
        ipad = JBUI.insets(0, 6)
        setTextAlign(align)
        val (text, attrs) = render(value)
        append(text, attrs)
        toolTipText = text
    }

    companion object {
        fun number(): CellRenderer = CellRenderer(SwingConstants.RIGHT) { v ->
            (if (v is Number) UiKit.formatCount(v.toLong()) else v?.toString().orEmpty()) to SimpleTextAttributes.REGULAR_ATTRIBUTES
        }

        fun grayNumber(): CellRenderer = CellRenderer(SwingConstants.RIGHT) { v ->
            (if (v is Number) UiKit.formatCount(v.toLong()) else v?.toString().orEmpty()) to SimpleTextAttributes.GRAYED_ATTRIBUTES
        }

        fun gray(): CellRenderer = CellRenderer { v -> v?.toString().orEmpty() to SimpleTextAttributes.GRAYED_ATTRIBUTES }

        fun bytes(): CellRenderer = CellRenderer(SwingConstants.RIGHT) { v ->
            (if (v is Number) UiKit.formatBytes(v.toInt()) else v?.toString().orEmpty()) to SimpleTextAttributes.GRAYED_ATTRIBUTES
        }

        /** Null / empty shown as an italic placeholder. */
        fun nullable(placeholder: String = "<null>"): CellRenderer = CellRenderer { v ->
            val s = v?.toString().orEmpty()
            if (s.isEmpty() || s == "<null>") placeholder to UiKit.ITALIC_GRAY_ATTRS
            else s to SimpleTextAttributes.REGULAR_ATTRIBUTES
        }

        /** Lag: 0 gray, >0 orange, large red. */
        fun lag(): CellRenderer = CellRenderer(SwingConstants.RIGHT) { v ->
            val n = (v as? Number)?.toLong() ?: 0L
            val attrs = when {
                n == 0L -> SimpleTextAttributes.GRAYED_ATTRIBUTES
                n < 1000L -> UiKit.WARN_ATTRS
                else -> UiKit.ERROR_ATTRS
            }
            UiKit.formatCount(n) to attrs
        }
    }
}
