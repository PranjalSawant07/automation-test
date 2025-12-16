const registry = require("../../../../../db-service/db/registry");
const responseCode = require("../../../../support/response_codes");
const modernAsync = require("../../../../../support/modernAsync");
const baseApiProcessing = require("../baseAPIProcessing");
const {inherits} = require("util");
const fields = require("../../../../../support/fields");
const {
    getAccessToken,
    downloadRepo,
    extractAndBuildTypedTreeOptimized,
    buildTypedTreeFromExistingPathOptimized,
    getBranchSHA
} = require("./../../../../support/GithubOctokitHelper");
const {oauthDownloadRepo, getOAuthBranchSHA} = require("./../../../../support/GithubOauthUtils");
const {services, serviceUnitLimit} = require("./../../../../support/constant");


const os = require('os');
const {Op} = require("sequelize");

let apiProcessing = function () {
    baseApiProcessing.call(this, {sourceFile: __filename});
    this.flowState = {}
};
inherits(apiProcessing, baseApiProcessing);

apiProcessing.prototype._process = async function (input) {
    let self = this;
    const {user_id, organization_id, owner, repo, branch, installationId, token, type, credential_id} = input.data;
    const flowState = {};
    try {
        await modernAsync.series([
            async function validateUser() {
                const user = await registry.users.findRow({condition: {id: user_id}});
                if (!user) {
                    flowState.status = responseCode.UserNotFound;
                    throw new Error("User not found");
                }
            },
            async function validateOrg() {
                const org = await registry.organizations.findRow({condition: {id: organization_id}});
                if (!org) {
                    flowState.status = responseCode.OrganizationNotExists;
                    throw new Error("Organization not found");
                }
                flowState.org = org;
            },
            async function getConnectorId() {
                flowState.connector = await registry.connectors.findRow({
                    condition: {
                        identifier: type
                    }
                });
                if (!flowState.connector) {
                    flowState.status = responseCode.ConnectorNotFound;
                    throw new Error("GitHub connector not found");
                }
            },
            async function validateConnector() {
                const orgConnectors = await registry.organization_connector.findAllRows({
                    condition: {
                        organization_id,
                        connector_id: flowState.connector.id,
                        status: {
                            [Op.ne]: 0,
                        },
                    }
                });

                if (!orgConnectors && orgConnectors.length <= 0) {
                    flowState.status = responseCode.ConnectorNotFound;
                    throw new Error("GitHub connector not found");
                }
            },
            async function getService() {
                flowState.service = await registry.services.findRow({
                    condition: {
                        identifier: services.CODEDOC
                    }
                });
            },
            async function getUnitLimit() {
                if (flowState.service) {
                    flowState.servicePricing = await registry.service_pricing.findRow({
                        condition: {
                            service_id: flowState.service.id
                        }
                    });
                }
            },
            async function fetchBranchSha() {
                if (type === 'github_app') {
                    flowState.branchSha = await getBranchSHA(owner, repo, branch, installationId);
                }
                if (type === 'github_oauth') {
                    flowState.branchSha = await getOAuthBranchSHA(owner, repo, branch, token);
                }
            },

            async function getMimeExclusion() {
                flowState.excludedMimes = await registry.file_type_log.findAllRows({});
                // Single pass to build both Sets simultaneously
                const {mimes, extensions} = flowState.excludedMimes.reduce((acc, mimeObj) => {
                    if (mimeObj.ignored === false) {
                        acc.mimes.add(mimeObj.mime);
                        acc.extensions.add(mimeObj.ext);
                    }
                    return acc;
                }, {mimes: new Set(), extensions: new Set()});

                flowState.bypassMimes = mimes;
                flowState.bypassExtensions = extensions;
            },
            async function fetchStructure() {
                let reuse = false;
                // Try to find existing repo record first
                flowState.repo = await registry.repo.findRow({
                    condition: {
                        organization_id,
                        account: owner,
                        repo,
                        branch,
                        type: 1
                    }
                });

                if (flowState.repo && flowState.repo.branch_sha && flowState.branchSha && flowState.repo.branch_sha === flowState.branchSha && flowState.repo.local_path) {
                    try {
                        const {
                            tree,
                            extractedPath,
                            file_type_log
                        } = await buildTypedTreeFromExistingPathOptimized(owner, repo, branch, flowState.repo.local_path, flowState.bypassMimes, flowState.servicePricing?.unit_limit || serviceUnitLimit.CODEDOC, flowState.org.code, {
                            mimeFromExt: true,
                            bypassExtensions: flowState.bypassExtensions
                        });
                        flowState.structure = tree;
                        flowState.extractedPath = extractedPath;
                        const excludedMimeSet = new Set(flowState.excludedMimes.map(item => item.mime));
                        flowState.currentExcludedMimes = file_type_log.filter(item => !excludedMimeSet.has(item.mime));
                        reuse = true;
                    } catch (e) {
                        console.error(e);
                        reuse = false;
                    }
                }

                if (!reuse) {
                    let zipPath;
                    console.log("Repo Downloading: " + type)
                    if (type === 'github_app') {
                        const access_token = await getAccessToken(installationId);
                        ({path: zipPath} = await downloadRepo(owner, repo, branch, access_token, flowState.org.code));
                    } else if (type === 'github_oauth') {
                        ({path: zipPath} = await oauthDownloadRepo(owner, repo, branch, token, flowState.org.code));
                    } else {
                        flowState.status = responseCode.Failure;
                        throw new Error("Invalid GitHub connection type: " + type);
                    }

                    console.log("Repo Downloaded")

                    const {
                        tree,
                        extractedPath,
                        file_type_log
                    } = await extractAndBuildTypedTreeOptimized(zipPath, owner, repo, branch, flowState.bypassMimes, flowState.servicePricing?.unit_limit || serviceUnitLimit.CODEDOC, flowState.org.code, {
                        mimeFromExt: true,
                        bypassExtensions: flowState.bypassExtensions
                    });
                    flowState.structure = tree;
                    flowState.extractedPath = extractedPath;
                    const excludedMimeSet = new Set(flowState.excludedMimes.map(item => item.mime));
                    flowState.currentExcludedMimes = file_type_log.filter(item => !!item.ext && !!item.mime && !excludedMimeSet.has(item.mime));
                }
            },
            async function addExcludedMimeType() {
                if (flowState.currentExcludedMimes && flowState.currentExcludedMimes.length > 0) {
                    registry.file_type_log.bulkCreateRows({
                        data: flowState.currentExcludedMimes.map(item => {
                            return {
                                ext: item.ext,
                                mime: item.mime,
                                ignored: true
                            };
                        })
                    })
                }
            },
            async function checkRepo() {
                if (flowState.structure) {
                    flowState.repo = await registry.repo.findRow({
                        condition: {
                            organization_id,
                            account: owner,
                            repo,
                            branch,
                            type: 1
                        }
                    });
                } else {
                    throw new Error("Error creating structure");
                }
            },
            async function createRepo() {
                if (!flowState.repo) {
                    flowState.repo = await registry.repo.createRow({
                        data: {
                            user_id,
                            organization_id,
                            account: owner,
                            repo,
                            branch,
                            type: 1,
                            credential_id: credential_id,
                            branch_sha: flowState.branchSha || null,
                            local_path: flowState.extractedPath || null,
                        }
                    });
                }
            },
            async function updateRepoIfNeeded() {
                if (flowState.repo) {
                    const toUpdate = {};
                    if (flowState.branchSha && flowState.repo.branch_sha !== flowState.branchSha) {
                        toUpdate.branch_sha = flowState.branchSha;
                    }
                    if (flowState.extractedPath && flowState.repo.local_path !== flowState.extractedPath) {
                        toUpdate.local_path = flowState.extractedPath;
                    }
                    if (flowState.repo.credential_id !== credential_id) {
                        toUpdate.credential_id = credential_id;
                    }
                    if (Object.keys(toUpdate).length > 0) {
                        await registry.repo.updateRow({
                            condition: {id: flowState.repo.id},
                            data: toUpdate,
                        });
                    }
                }
            },
            async function insertStructureToDb() {
                if (flowState.structure) {
                    flowState.dbStructure = await registry.repo_structure.createRow({
                        data: {
                            repo_id: flowState.repo.id,
                            structure: flowState.structure[0],
                        }
                    });
                } else {
                    throw new Error("Error inserting into db");
                }
            },
        ]);

        return {
            [fields.status]: responseCode.Success,
            [fields.message]: "Repository structure fetched successfully",
            [fields.data]: {
                structure: flowState.structure,
                structure_id: flowState.dbStructure.id,
                repo_id: flowState.repo.id
            }
        };
    } catch (err) {
        console.log(err)
        return {
            [fields.status]: flowState.status || responseCode.Failure,
            [fields.message]: err.message || "Error fetching repository structure",
            [fields.errorStack]: err
        };
    }
};

module.exports = apiProcessing;
