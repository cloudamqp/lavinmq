function editItem (form, item, valueFactories) {
  valueFactories = valueFactories ?? {}
  form = form instanceof window.HTMLFormElement ? form : document.querySelector(form)
  form.classList.add('edit-mode')
  const pkfield = form.querySelector('[data-primary-key]')
  if (pkfield) {
    pkfield.disabled = true
  }
  form.querySelectorAll('input, select, textarea').forEach(input => {
    let value = item[input.name]
    if (!value && item.value) { value = item.value[input.name] }
    if (valueFactories[input.name]) { value = valueFactories[input.name](item) }
    if (input instanceof window.HTMLSelectElement) {
      input.selectedIndex = Array.from(input.options).findIndex(i => i.value === value)
    } else if (input.type === 'checkbox') {
      input.checked = !!value
    } else {
      // Missing values should render as empty, not as the string "undefined"
      input.value = value ?? ''
    }
    input.dispatchEvent(new Event('change'))
  })
}
document.addEventListener('DOMContentLoaded', function () {
  document.querySelectorAll('form').forEach(form => {
    form.addEventListener('formdata', evt => {
      // Disabled fields wont be included in formdata, so this is a
      // workaround when we edit an entity
      const pkfield = form.querySelector('[data-primary-key]')
      if (pkfield && pkfield.disabled) {
        evt.formData.set(pkfield.name, pkfield.value)
      }
    })
    const dialog = form.closest('dialog')
    form.addEventListener('reset', _ => {
      if (form.classList.contains('edit-mode')) {
        form.classList.remove('edit-mode')
        form.querySelector('[data-primary-key]').disabled = false
      }
      // A reset <button> inside a <form> only runs its native reset behavior —
      // commandfor is never invoked for submit/reset buttons, so Cancel (type=reset)
      // can't close its dialog declaratively. Do it here instead.
      if (dialog?.open) dialog.close()
    })
    // However the dialog closes (Cancel, Escape, backdrop click, or a successful
    // save), leave it ready for "Add" next time rather than stuck showing stale
    // "Edit" data.
    dialog?.addEventListener('close', () => {
      if (form.classList.contains('edit-mode')) form.reset()
    })
  })
})
export {
  editItem
}
