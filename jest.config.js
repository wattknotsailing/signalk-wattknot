// The gate: 100% or the build fails. Same bar as the hub and relay this plugin
// talks to. Coverage is collected from the shipped code and from the module
// that decides what a release puts on a boat (tools/shrinkwrap.js), so a test
// helper that is never fully exercised cannot hide a gap in either.
// tools/check-install.js is left out: it only runs npm, and both workflows
// prove it by running it.
module.exports = {
  testEnvironment: 'node',
  collectCoverage: true,
  collectCoverageFrom: ['index.js', 'lib/**/*.js', 'tools/shrinkwrap.js'],
  coverageThreshold: {
    global: { lines: 100, branches: 100, functions: 100, statements: 100 }
  }
}
