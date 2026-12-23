// What @trevrpc/cli exports: where npm installed the trevrpc executable, from the package of this
// platform, one of its optional dependencies. Tools that run trevrpc many times start it themselves,
// without the launcher, trevrpc.js, which is a Node process of its own.
"use strict";

const { optionalDependencies } = require("./package.json");

/** The path of the executable. Throws an error that says what to do if there is none. */
exports.findExecutable = () => {
  const platform = `${process.platform}-${process.arch}`;
  const name = `@trevrpc/cli-${platform}`;
  if (!Object.hasOwn(optionalDependencies, name)) {
    throw new Error(
      `@trevrpc/cli has no executable for ${platform}; see ` +
        "https://trev.zip/llc/TrevRPC/src/branch/main/cli#install for other ways to install it",
    );
  }
  const file = process.platform === "win32" ? "trevrpc.exe" : "trevrpc";
  try {
    return require.resolve(`${name}/bin/${file}`);
  } catch (error) {
    throw new Error(
      `${name} isn't installed; reinstall @trevrpc/cli with its optional dependencies, on the ` +
        "platform that runs it",
      { cause: error },
    );
  }
};
