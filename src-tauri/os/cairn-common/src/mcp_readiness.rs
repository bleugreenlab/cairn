pub const TOOLS_LISTED_FILE_ENV: &str = "CAIRN_TOOLS_LISTED_FILE";

// WHY: agy starts the Cairn server in its own protected launch folder, so the job's directory has
// to be named for the server to report it.
pub const SESSION_CWD_ENV: &str = "CAIRN_SESSION_CWD";
