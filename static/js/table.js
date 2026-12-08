import * as Pagination from './pagination.js'
import * as TableHeaderSort from './tableheadersort.js'
import { UrlDataSource } from './datasource.js'
import * as Poller from './poller.js'

function renderTable (id, options = {}, renderRow) {
  const countId = options.countId ?? 'pagename-label'
  const dataSource = options.dataSource ?? new UrlDataSource(options.url)
  const table = document.getElementById(id)
  const grandparent = table.parentElement && table.parentElement.parentElement
  const tableHeader = grandparent ? grandparent.querySelector(':scope > .table-header') : null
  const subheader = grandparent ? grandparent.querySelector(':scope > .table-subheader') : null
  const container = tableHeader || table.parentElement
  const keyColumns = options.keyColumns
  const events = new EventTarget()

  if (options.columnSelector) {
    renderColumnSelector(table, subheader)
  }

  if (options.search) {
    renderSearch(container, dataSource)
  }

  if (options.pagination) {
    const paginationCell = document.createElement('div')
    table.closest('.table-wrapper').insertAdjacentElement('afterend', paginationCell)
    const paginationContainer = document.createElement('div')
    paginationCell.appendChild(paginationContainer)
    paginationContainer.classList.add('pagination')
    Pagination.create(paginationContainer, dataSource)
  }
  if (table.querySelector('th[data-sort-key]')) {
    TableHeaderSort.create(table, dataSource)
  }

  dataSource.on('update', updateTable)
  dataSource.on('update', () => updatePageInfo(subheader))
  dataSource.on('error', error => {
    console.log(error)
    toggleDisplayError(id, 'Error fetching data: ' + error.detail)
  })
  if (dataSource.autoReload) {
    Poller.start(signal => dataSource.reload({ signal }))
  } else {
    dataSource.reload()
  }

  function on (event, args) {
    events.addEventListener(event, args)
  }

  function reload () {
    dataSource.reload()
  }

  function updateTable () {
    const items = dataSource.items
    const totalCount = dataSource.totalCount
    document.getElementById(countId).textContent = totalCount
    const table = document.getElementById(id)
    const t = table.tBodies[0]
    if (!Array.isArray(items) || items.length === 0) {
      t.textContent = ''
      const tr = t.appendChild(document.createElement('tr'))
      const td = tr.appendChild(document.createElement('td'))
      td.colSpan = Array.from(table.tHead.rows[0].children).reduce((sum, item) => sum + item.colSpan, 0)
      td.classList.add('center')
      td.textContent = 'Nope, nothing to see here.'
      return
    }

    toggleDisplayError(id, false)
    const rowsByKey = new Map(Array.from(t.rows, row => [rowKey(row), row]))
    for (let i = 0; i < items.length; i++) {
      const item = items[i]
      const currentRow = t.rows[i]
      try {
        const foundRow = rowsByKey.get(itemKey(item))
        if (foundRow) {
          // Item is display, update that row
          renderRow(foundRow, item, false)
          // And make sure the row is in the right place
          if (foundRow !== currentRow) {
            t.insertBefore(foundRow, currentRow)
          }
        } else {
          // New item, create new row
          const tr = t.insertRow(i)
          setKeyAttributes(tr, item)
          renderRow(tr, item, true)
        }
      } catch (e) {
        toggleDisplayError(id, item.error || e.message)
      }
    }

    let rowsToDelete = t.rows.length - items.length
    while (rowsToDelete-- > 0) {
      t.deleteRow(t.rows.length - 1)
    }
    events.dispatchEvent(new window.CustomEvent('updated'))
  }

  // Rows store each key column as a JSON string in data-* attributes (see setKeyAttributes),
  // so a row and the item it was rendered from produce the same key.
  function rowKey (row) {
    return keyColumns.map(key => row.dataset[key]).join('\n')
  }

  function itemKey (item) {
    return keyColumns.map(key => JSON.stringify(item[key])).join('\n')
  }

  function setKeyAttributes (tr, item) {
    keyColumns.forEach(key => { tr.dataset[key] = JSON.stringify(item[key]) })
  }

  function renderSearch (container, dataSource) {
    const form = document.createElement('form')
    form.classList.add('form')
    form.addEventListener('submit', (e) => { e.preventDefault() })

    const filterInput = document.createElement('input')
    filterInput.type = 'search'
    filterInput.classList.add('filter-table')
    filterInput.placeholder = 'Filter regex'

    if (container.dataset.clearSearch === '1') dataSource.searchTerm = ''
    filterInput.value = dataSource.searchTerm ?? ''
    form.appendChild(filterInput)
    container.insertBefore(form, container.children[0])

    let liveType
    const apply = () => {
      dataSource.searchTerm = filterInput.value
      dataSource.page = 1
      clearTimeout(liveType)
      reload()
    }
    filterInput.addEventListener('input', () => {
      clearTimeout(liveType)
      liveType = setTimeout(apply, 500)
    })
    filterInput.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        e.preventDefault()
        apply()
      } else if (e.key === 'Escape') {
        if (filterInput.value) {
          filterInput.value = ''
          apply()
        }
      }
    })

    // Fires when the native clear “×” is clicked (because type="search")
    filterInput.addEventListener('search', () => {
      if (filterInput.value === '' && dataSource.searchTerm) { apply() }
    })

    dataSource.on('update', _ => {
      if (filterInput !== document.activeElement) {
        filterInput.value = dataSource.searchTerm
      }
    })
  }

  function updatePageInfo (subheader) {
    const pageInfoEl = subheader?.querySelector('.table-page-info')
    if (!pageInfoEl) return

    const total = dataSource.filteredCount
    const pageSize = dataSource.items.length
    const page = dataSource.page ?? 1

    if (total === 0) {
      pageInfoEl.textContent = '0 results'
      return
    }

    // Calculate the row range for the current page.
    // dataSource.pageSize holds the configured page size;
    // fall back to the current items length if unavailable.
    const configuredPageSize = dataSource.pageSize ?? pageSize
    const firstRow = (page - 1) * configuredPageSize + 1
    const lastRow = firstRow + pageSize - 1

    pageInfoEl.textContent = `${firstRow}–${lastRow} of ${total}`
  }

  return { updateTable, reload, on }
}

function renderCell (tr, column, value, classList = '') {
  const cell = tr.cells[column] || buildCells(tr, column)
  if (value instanceof window.Element) {
    if (cell.firstChild) {
      cell.replaceChild(value, cell.firstChild)
    } else {
      cell.appendChild(value)
    }
  } else {
    const text = value == null ? '' : value.toString()
    if (cell.textContent !== text) {
      cell.textContent = text
    }
  }
  if (cell.classList.contains('hide')) return
  cell.classList = classList
  return cell
}

function buildCells (tr, index) {
  const headerCells = tr.closest('table').tHead.rows[0].cells
  while (tr.cells.length <= index) {
    const cell = tr.insertCell(-1)
    if (headerCells[cell.cellIndex]?.classList.contains('hide')) {
      cell.classList.add('hide')
    }
  }
  return tr.cells[index]
}

function columnSelectorCacheKey (table) {
  return `hiddenTableCols${window.location.pathname}${table.id}`
}

function setHiddenColumns (table, state) {
  const cacheKey = columnSelectorCacheKey(table)
  window.sessionStorage.setItem(cacheKey, JSON.stringify(Array.from(state)))
}

function getHiddenColumns (table) {
  const cacheKey = columnSelectorCacheKey(table)
  return new Set(JSON.parse(window.sessionStorage.getItem(cacheKey) || '[]'))
}

function toggleCol (table, colIndex) {
  const allCol = table.querySelectorAll(`tr > *:nth-child(${colIndex + 1})`)
  for (let i = 0; i < allCol.length; i++) {
    allCol[i].classList.toggle('hide')
  }
}

function renderColumnSelector (table, subheader) {
  const container = subheader ?? table.parentElement
  container.insertAdjacentHTML('afterbegin', '<a class="col-toggle" title="Columns" aria-label="Columns"><span>Columns</span></a>')
  const target = subheader ? container : container.parentElement

  const hiddenColumns = getHiddenColumns(table)
  hiddenColumns.forEach(i => {
    toggleCol(table, i)
  })

  function close () {
    target.querySelectorAll('.tooltip').forEach(el => {
      target.removeChild(el)
    })
  }

  container.addEventListener('click', e => {
    if (!e.target.closest('.col-toggle')) return true
    const tooltip = target.querySelector('.tooltip')
    if (tooltip) return close()
    let str = '<form class="form tooltip"><a class="close">&times;</a>'
    const allCol = table.getElementsByTagName('th')
    for (let i = 0; i < allCol.length; i++) {
      const col = allCol[i]
      if (col.innerHTML.length === 0) {
        continue
      }
      const checked = !col.classList.contains('hide') ? 'checked' : ''
      str += `<label>
                  <span>${col.innerHTML}</span>
                  <input type="checkbox" class="col-toggle-checkbox" ${checked} data-index=${i}>
                </label>`
    }
    str += '</form>'
    target.insertAdjacentHTML('beforeend', str)
  })

  target.addEventListener('click', e => {
    if (e.target.classList.contains('close')) close()
  })

  target.addEventListener('change', e => {
    if (!e.target.classList.contains('col-toggle-checkbox')) return true
    const i = parseInt(e.target.dataset.index)
    toggleCol(table, i)
    const hiddenColumns = getHiddenColumns(table)
    if (hiddenColumns.has(i)) {
      hiddenColumns.delete(i)
    } else {
      hiddenColumns.add(i)
    }
    setHiddenColumns(table, hiddenColumns)
  })

  document.addEventListener('keyup', e => {
    if (e.key === 'Escape') close()
  })
}

function toggleDisplayError (tableID, message = null) {
  const tableError = document.getElementById(`${tableID}-error`)
  if (message) {
    tableError.style.display = 'block'
    tableError.textContent = 'Something went wrong: ' + message
  } else {
    tableError.style.display = 'none'
    tableError.textContent = ''
  }
}

export { renderCell, renderTable, toggleDisplayError }
