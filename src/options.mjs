// Constructors reject option names they do not define, so a misspelled or renamed
// option (such as the pre-rename maxEventsPerWatch) cannot silently fall back to a default.
export function unknownOptions(options, allowed) {
  if (options === undefined) return false;
  if (options === null || typeof options !== 'object' || Array.isArray(options)) return true;
  return Object.keys(options).some(key => !allowed.has(key));
}
