/** Shared filesystem tree policy for local persistent profiles and remote archives. */
export const MAX_TREE_DEPTH = 128;

const ROOT_SINGLETON_PATTERN = /^Singleton(?:Socket|Lock|Cookie)$/;

export function isRootSingletonEntry(name: string): boolean {
  return ROOT_SINGLETON_PATTERN.test(name);
}

export function isTransientProfilePath(name: string): boolean {
  return (
    /^(profile\/)?(Singleton(?:Socket|Lock|Cookie)|DevToolsActivePort)$/.test(name) ||
    /^(profile\/)?Default\/(Sessions|Session Storage|Cache|Code Cache|GPUCache|DawnGraphiteCache|DawnWebGPUCache)(\/|$)/.test(
      name,
    ) ||
    /^(profile\/)?Default\/Service Worker\/(CacheStorage|ScriptCache)(\/|$)/.test(
      name,
    ) ||
    /^(profile\/)?(GPUCache|ShaderCache|GrShaderCache|GraphiteDawnCache|Crashpad|Safe Browsing|component_crx_cache|OptimizationGuidePredictionModels)(\/|$)/.test(
      name,
    )
  );
}

export function validProfileTreeDepth(relativePath: string): boolean {
  return relativePath.split("/").length <= MAX_TREE_DEPTH;
}
