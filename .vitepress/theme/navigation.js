// Whether the page before this one in the tab's history is part of this
// site, so a back button can use the browser's back action without leaving.

let navigated = false

// Called on each page change within the site after the first page load.
export function noteNavigation() {
  navigated = true
}

// After a full page load (a reload, or a link from another site) the only
// clue is the referrer. A new tab has no history even with a referrer.
export function canGoBack() {
  if (navigated) return true
  try {
    return history.length > 1 && new URL(document.referrer).origin === location.origin
  } catch {
    return false
  }
}
