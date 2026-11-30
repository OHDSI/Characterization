context("ExportingCsvFiles")
library(dplyr)

tempFolderCsv <- file.path(tempdir(),"exporting")
withr::defer(unlink(tempFolderCsv, recursive = TRUE, force = TRUE), testthat::teardown_env())
dir.create(tempFolderCsv, recursive = TRUE, showWarnings = FALSE)

tempFolderCsv2 <- file.path(tempdir(),"results")
withr::defer(unlink(tempFolderCsv2, recursive = TRUE, force = TRUE), testthat::teardown_env())
dir.create(tempFolderCsv2, recursive = TRUE, showWarnings = FALSE)

tempFolderCsv3 <- file.path(tempdir(),"attrition")
withr::defer(unlink(tempFolderCsv3, recursive = TRUE, force = TRUE), testthat::teardown_env())
dir.create(tempFolderCsv3, recursive = TRUE, showWarnings = FALSE)

dir.create(file.path(tempFolderCsv, 'test_1'))
withr::defer(unlink(file.path(tempFolderCsv, 'test_1'), recursive = TRUE, force = TRUE), testthat::teardown_env())

dir.create(file.path(tempFolderCsv, 'test_2'))
withr::defer(unlink(file.path(tempFolderCsv, 'test_2'), recursive = TRUE, force = TRUE), testthat::teardown_env())

dir.create(file.path(tempFolderCsv, 'test_3'))
withr::defer(unlink(file.path(tempFolderCsv, 'test_3'), recursive = TRUE, force = TRUE), testthat::teardown_env())


test_that("addDbAndSettings works for single table", {

  andromeda <- Andromeda::andromeda()
  andromeda$singleTable <- data.frame(
    column1 = 1:5,
    column2 = rep('empty', 5)
  )

  andromeda <- addDbAndSettings(
    andromeda = andromeda,
    databaseId = 1,
    settingId = 'madeup'
  )

  testthat::expect_true(names(andromeda) == 'singleTable')
  testthat::expect_true(sum(colnames(andromeda$singleTable) %in%
                          c("column1", "column2", "databaseId", "settingId")) == 4)
  testthat::expect_true(unique(as.data.frame(andromeda$singleTable)$databaseId) == 1)
  testthat::expect_true(unique(as.data.frame(andromeda$singleTable)$settingId) == 'madeup')

})


test_that("addDbAndSettings works for multiple tables including empty", {

  andromeda <- Andromeda::andromeda()
  andromeda$firstTable <- data.frame(
    column1 = 1:5,
    column2 = rep('empty', 5)
  )

  andromeda$secondTable <- data.frame(
    column3 = 1:5,
    column4 = rep('empty', 5)
  )

  # checking it works with empty
  andromeda$emptyTable <- data.frame(
    column5 = 1,
    column6 = 'fake'
  )[-1,]

  andromeda <- addDbAndSettings(
    andromeda = andromeda,
    databaseId = 1,
    settingId = 'madeup'
  )

  testthat::expect_true(sum(names(andromeda) %in% c('firstTable','secondTable', 'emptyTable')) == 3)
  testthat::expect_true(sum(colnames(andromeda$firstTable) %in%
                              c("column1", "column2", "databaseId", "settingId")) == 4)
  testthat::expect_true(sum(colnames(andromeda$secondTable) %in%
                              c("column3", "column4", "databaseId", "settingId")) == 4)
  testthat::expect_true(sum(colnames(andromeda$emptyTable) %in%
                              c("column5", "column6", "databaseId", "settingId")) == 4)

  testthat::expect_true(unique(as.data.frame(andromeda$firstTable)$databaseId) == 1)
  testthat::expect_true(unique(as.data.frame(andromeda$firstTable)$settingId) == 'madeup')
  testthat::expect_true(unique(as.data.frame(andromeda$secondTable)$databaseId) == 1)
  testthat::expect_true(unique(as.data.frame(andromeda$secondTable)$settingId) == 'madeup')

  testthat::expect_true(nrow(as.data.frame(andromeda$emptyTable)) == 0)

})

test_that("saveCharacterizationAndromeda", {

  andromeda <- Andromeda::andromeda()
  andromeda$firstTable <- data.frame(
    column1 = 1:5,
    column2 = rep('empty', 5)
  )

  saveCharacterizationAndromeda(
    andromeda = andromeda,
    outputFolder = tempFolderCsv
  )

  testthat::expect_true(file.exists(file.path(tempFolderCsv, 'result')))

  andromeda <- Andromeda::loadAndromeda(file.path(tempFolderCsv, 'result'))

  testthat::expect_true(names(andromeda) == 'firstTable')

  testthat::expect_identical(
    as.data.frame(andromeda$firstTable),
    data.frame(
      column1 = 1:5,
      column2 = rep('empty', 5)
    )

  )

})


test_that("exportAndromedaSubfilesToCsv", {

  andromeda1 <- Andromeda::andromeda()
  andromeda1$analysisRef <- data.frame(
    analysisId = 1:3,
    databaseId = 1,
    settingId = rep('hello', 3)
  )
  andromeda1$covariateRef <- data.frame(
    covariateId = 1:5,
    databaseId = 1,
    settingId = rep('none', 5)
  )
  andromeda1$targetCovariates <- data.frame(
    covariateId = 1:5,
    databaseId = 1,
    settingId = rep('none', 5),
    sumValue = c(4,20,100,2,25),
    averageValue = c(4,20,100,2,25)/200
  )

  andromeda2 <- Andromeda::andromeda()
  andromeda2$analysisRef <- data.frame(
    analysisId = 1,
    databaseId = 1,
    settingId = rep('hi', 1)
  )
  andromeda2$covariateRef <- data.frame(
    covariateId = 1,
    databaseId = 1,
    settingId = rep('none', 1)
  )

  Andromeda::saveAndromeda(
    andromeda = andromeda1,
    fileName = file.path(tempFolderCsv, 'test_1', 'result')
      )
  Andromeda::saveAndromeda(
    andromeda = andromeda2,
    fileName = file.path(tempFolderCsv, 'test_2', 'result')
  )

  # 1) General test

  exportAndromedaSubfilesToCsv(
    executionPath = tempFolderCsv,
    outputFolder = tempFolderCsv2,
    csvFilePrefix = '',
    minCellCount = 0,
    tablesToExport = c("analysisRef", "covariateRef")
  )

  # make sure two csv files exist
  testthat::expect_true(sum(c("analysis_ref.csv", "covariate_ref.csv") %in% dir(tempFolderCsv2)) == 2)

  # make sure nrows are correct
  analysisRef <- read.csv(file.path(tempFolderCsv2, "analysis_ref.csv"))
  testthat::expect_true(nrow(analysisRef) == 4)

  covRef <- read.csv(file.path(tempFolderCsv2, "covariate_ref.csv"))
  testthat::expect_true(nrow(covRef) == 5) # Not correct

  # check tracker
  #readRDS(file.path(tempFolderCsv2, 'tracker.rds'))

  # make sure all columns are there
  testthat::expect_true(sum(colnames(analysisRef) %in% c('analysis_id', 'database_id', 'setting_id')) == 3)
  testthat::expect_true(sum(colnames(covRef) %in% c('covariate_id', 'database_id', 'setting_id')) == 3)


  # 2) Testing csv prefix
  exportAndromedaSubfilesToCsv(
    executionPath = tempFolderCsv,
    outputFolder = tempFolderCsv2,
    csvFilePrefix = 'c_',
    minCellCount = 0,
    tablesToExport = c("analysisRef", "covariateRef")
  )

  testthat::expect_true(sum(c("c_analysis_ref.csv", "c_covariate_ref.csv") %in% dir(tempFolderCsv2)) == 2)



  # 3) Testing minCellCount - censoring of every table is tested below
  exportAndromedaSubfilesToCsv(
    executionPath = tempFolderCsv,
    outputFolder = tempFolderCsv2,
    csvFilePrefix = 'c_',
    minCellCount = 10000,
    tablesToExport = c("analysisRef", "covariateRef", "targetCovariates")
  )

  testthat::expect_true(sum(c("c_analysis_ref.csv", "c_covariate_ref.csv", "c_target_covariates.csv") %in% dir(tempFolderCsv2)) == 3)

  targetCovs <- read.csv(file.path(tempFolderCsv2, "c_target_covariates.csv"))
  testthat::expect_true(nrow(targetCovs) == 5)

  testthat::expect_true(unique(targetCovs$sum_value) == -10000)
  testthat::expect_true(is.na(unique(targetCovs$average_value)))

})


makeExportIncidence <- function(targetId) {
  data.frame(
    refId = 1,
    sourceName = "db",
    characterizationTargetId = targetId,
    tarId = 1,
    subgroupId = 0,
    outcomeId = c(1, 2, 3),
    ageGroupId = 1,
    genderId = 8507,
    genderName = "MALE",
    startYear = 2020,
    personsAtRiskPe = c(100, 3, 0),
    personsAtRisk = c(100, 3, 0),
    personDaysPe = c(5000, 300, 0),
    personDays = c(5000, 300, 0),
    personOutcomesPe = c(50, 2, 0),
    personOutcomes = c(50, 2, 0),
    outcomesPe = c(60, 2, 0),
    outcomes = c(60, 2, 0),
    incidenceProportionP100p = c(9.876e-12, 66.6666666667, 0),
    incidenceRateP100py = c(1.234e-11, 0.6666666667, 0),
    databaseId = 1,
    settingId = "s"
  )
}

test_that("exportAndromedaSubfilesToCsv exports CohortIncidence tables with SQL", {

  executionPath <- file.path(tempdir(), "sqlExportJobs")
  outputPath <- file.path(tempdir(), "sqlExportResults'quoted")
  withr::defer(unlink(c(executionPath, outputPath), recursive = TRUE, force = TRUE))

  for (i in 1:2) {
    dir.create(file.path(executionPath, paste0("job_", i)), recursive = TRUE)
    andromeda <- Andromeda::andromeda()
    incidence <- makeExportIncidence(i)
    target <- data.frame(refId = 1, characterizationTargetId = i, targetName = paste0("t", i))
    if (i == 2L) {
      incidence <- incidence[rev(names(incidence))]
      target <- target[rev(names(target))]
    }
    andromeda$incidenceSummary <- incidence
    andromeda$targetDef <- target
    Andromeda::saveAndromeda(andromeda, file.path(executionPath, paste0("job_", i), "result"))
    Andromeda::close(andromeda)
  }

  exportAndromedaSubfilesToCsv(
    executionPath = executionPath,
    outputFolder = outputPath,
    csvFilePrefix = "c_",
    minCellCount = 5,
    tablesToExport = c("incidenceSummary", "targetDef")
  )

  lines <- readLines(file.path(outputPath, "c_incidence_summary.csv"))
  # one header and 3 rows from each of the two job folders
  testthat::expect_equal(sum(grepl("^ref_id,", lines)), 1)
  testthat::expect_equal(length(lines), 7)
  target <- read.csv(file.path(outputPath, "c_target_def.csv"))
  testthat::expect_equal(target$characterization_target_id, 1:2)
  testthat::expect_equal(target$target_name, c("t1", "t2"))

  result <- read.csv(file.path(outputPath, "c_incidence_summary.csv"))
  testthat::expect_equal(nrow(result), 6)
  # the rows below minCellCount are censored and their rates blanked
  testthat::expect_equal(result$persons_at_risk[1:3], c(100, -5, 0))
  testthat::expect_equal(result$outcomes[1:3], c(60, -5, 0))
  testthat::expect_equal(result$person_outcomes[1:3], c(50, -5, 0))
  testthat::expect_true(is.na(result$incidence_rate_p_100py[2]))
  testthat::expect_true(is.na(result$incidence_proportion_p_100p[2]))
  testthat::expect_equal(result$characterization_target_id, rep(1:2, each = 3L))
  testthat::expect_identical(result$incidence_rate_p_100py[c(1, 4)], rep(1.234e-11, 2))
  testthat::expect_identical(result$incidence_proportion_p_100p[c(1, 4)], rep(9.876e-12, 2))
  # Counts are still written as integers.
  testthat::expect_true(grepl(",5000,", lines[2], fixed = TRUE))

})

test_that("incompatible job columns leave the previous files intact and allow a retry", {
  executionPath <- withr::local_tempdir()
  outputPath <- withr::local_tempdir()
  writeJob <- function(name, data) {
    path <- file.path(executionPath, name)
    if (!dir.exists(path)) dir.create(path)
    andromeda <- Andromeda::andromeda()
    on.exit(Andromeda::close(andromeda))
    andromeda$targetDef <- data
    Andromeda::saveAndromeda(andromeda, file.path(path, "result"), overwrite = TRUE)
  }
  export <- function() {
    exportAndromedaSubfilesToCsv(executionPath, outputPath, tablesToExport = "targetDef")
  }
  csvFile <- file.path(outputPath, "c_target_def.csv")

  writeJob("job_1", data.frame(refId = 1L, targetName = "first"))
  writeJob("job_2", data.frame(refId = 2L, targetName = "second"))
  export()
  testthat::expect_true(checkExport(outputPath))
  previous <- readLines(csvFile)

  writeJob("job_2", data.frame(refId = 3L, sourceName = "incompatible"))
  testthat::expect_error(
    export(),
    "Cannot append targetDef from job job_2: incompatible CSV columns (missing: target_name; extra: source_name)",
    fixed = TRUE
  )
  testthat::expect_false(checkExport(outputPath))
  testthat::expect_identical(readLines(csvFile), previous)
  testthat::expect_length(list.files(outputPath, pattern = "^\\.csv-export-", all.files = TRUE), 0L)

  writeJob("job_2", data.frame(targetName = "retried", refId = 3L))
  export()
  testthat::expect_true(checkExport(outputPath))
  testthat::expect_equal(read.csv(csvFile), data.frame(ref_id = c(1L, 3L), target_name = c("first", "retried")))
})

test_that("small incidence rates survive the results database upload", {
  testthat::skip_if_not_installed("RSQLite")
  outputPath <- withr::local_tempdir()
  andromeda <- Andromeda::andromeda()
  withr::defer(Andromeda::close(andromeda))
  andromeda$incidenceSummary <- makeExportIncidence(1)
  exportTableToCsvWithSql(
    andromeda, "incidenceSummary", file.path(outputPath, "c_incidence_summary.csv"), minCellCount = 5
  )

  details <- createSqliteDatabase(outputPath)
  connection <- DatabaseConnector::connect(details)
  withr::defer(DatabaseConnector::disconnect(connection))
  spec <- utils::read.csv(system.file("settings", "resultsDataModelSpecification.csv", package = "Characterization"))
  spec <- spec[spec$table_name == "incidence_summary", ]
  DBI::dbExecute(connection, paste0(
    "CREATE TABLE c_incidence_summary (", paste(spec$column_name, spec$data_type, collapse = ", "), ")"
  ))
  insertResultsToDatabase(details, "main", outputPath, includedFiles = "incidence_summary")

  result <- DBI::dbGetQuery(
    connection,
    paste(
      "SELECT outcomes, incidence_rate_p_100py, incidence_proportion_p_100p",
      "FROM c_incidence_summary ORDER BY outcome_id"
    )
  )
  testthat::expect_equal(as.numeric(result$outcomes), c(60, -5, 0))
  testthat::expect_identical(result$incidence_rate_p_100py, c(1.234e-11, NA_real_, 0))
  testthat::expect_identical(result$incidence_proportion_p_100p, c(9.876e-12, NA_real_, 0))
})


test_that("removeRedundant", {

  andromeda1 <- Andromeda::andromeda()
  andromeda1$analysisRef <- data.frame(
    analysisId = 1:100,
    databaseId = 1,
    settingId = rep('hello', 100)
  )
  andromeda1$covariateRef <- data.frame(
    covariateId = 1:20,
    databaseId = 1,
    settingId = rep('none', 20)
  )


  anIds <- as.data.frame(
    andromeda1$analysisRef
  ) %>%
    dplyr::filter(.data$analysisId %in% c(1,99)) %>%
    dplyr::mutate(
      uniqueId = paste0(.data$settingId, "-", as.character(format(as.double(.data$analysisId), nsmall = 0,  scientific = FALSE, trim = TRUE )))
    ) %>%
    dplyr::select("uniqueId") %>%
    dplyr::pull()

  covIds <- as.data.frame(
    andromeda1$covariateRef
  ) %>%
    dplyr::filter(.data$covariateId %in% c(5,6,18)) %>%
    dplyr::mutate(
      uniqueId = paste0(.data$settingId, "-", as.character(format(as.double(.data$covariateId), nsmall = 0,  scientific = FALSE, trim = TRUE )))
    ) %>%
    dplyr::select("uniqueId") %>%
    dplyr::pull()

  tracker <- list(
    covariateRefTracker = covIds,
    analysisRefTracker = anIds
  )

  saveRDS(tracker, file.path(tempFolderCsv2, 'tracker.rds'))


  # 1) covariateRef

  covref <- removeRedundant(
    andromeda = andromeda1,
    tableName = 'covariateRef',
    csvTrackerFile = file.path(tempFolderCsv2, 'tracker.rds')
  )

  # 17 new ids should be added
  updatedTracker <- readRDS(file.path(tempFolderCsv2, 'tracker.rds'))
  testthat::expect_true(length(updatedTracker$covariateRefTracker) == 20)
  # covariateIds c(5,6,18) should be gone
  testthat::expect_true(nrow(as.data.frame(covref)) == 17)
  testthat::expect_true(sum(as.data.frame(covref)$covariateId %in% c(5,6,18)) == 0)



  # 1) analysisRef

  anref <- removeRedundant(
    andromeda = andromeda1,
    tableName = 'analysisRef',
    csvTrackerFile = file.path(tempFolderCsv2, 'tracker.rds')
  )

  # 17 new ids should be added
  updatedTracker <- readRDS(file.path(tempFolderCsv2, 'tracker.rds'))
  testthat::expect_true(length(updatedTracker$analysisRefTracker) == 100)
  # analysisIds c(1,99) should be gone
  testthat::expect_true(nrow(as.data.frame(anref)) == 98)
  testthat::expect_true(sum(as.data.frame(anref)$analysisId %in% c(1,99)) == 0)


})

test_that("results censoring rules reject invalid conditions and column names", {
  rulesFile <- withr::local_tempfile(fileext = ".csv")
  header <- "table_name,count_columns,censor_when,blank_columns,blank_when"

  writeLines(c(header, "target_covariates,sum_value,unknown,average_value,rule_matches"), rulesFile)
  testthat::expect_error(loadResultsCensoringRules(rulesFile), "expected count columns and a valid censor_when")

  writeLines(c(header, "target_covariates,sum_value,below_minimum,typo,rule_matches"), rulesFile)
  testthat::expect_error(loadResultsCensoringRules(rulesFile), "unknown columns: typo")

  writeLines(c(
    header,
    paste0(
      "dechallenge_rechallenge,dechallenge_fail|dechallenge_success,nonzero_below_minimum,",
      "pct_dechallenge_fail,post_censor_count_negative"
    )
  ), rulesFile)
  testthat::expect_error(loadResultsCensoringRules(rulesFile), "invalid blank_when")
})

test_that("SQL export reports a missing count required for censoring", {
  andromeda <- Andromeda::andromeda()
  withr::defer(Andromeda::close(andromeda))
  andromeda$targetCovariates <- data.frame(averageValue = 0.5)
  csvFile <- withr::local_tempfile(fileext = ".csv")

  testthat::expect_error(
    exportTableToCsvWithSql(andromeda, "targetCovariates", csvFile, minCellCount = 5, jobName = "job_1"),
    "Cannot censor targetCovariates from job job_1: missing count columns: sum_value",
    fixed = TRUE
  )
  testthat::expect_false(file.exists(csvFile))
})

test_that("exportAndromedaSubfilesToCsv censors each table", {

  executionPath <- file.path(tempdir(), "censorJobs")
  outputPath <- file.path(tempdir(), "censorResults")
  withr::defer(unlink(c(executionPath, outputPath), recursive = TRUE, force = TRUE))
  dir.create(file.path(executionPath, "job_1"), recursive = TRUE)

  stats <- function(prefix, n) {
    names <- c("MinValue", "MaxValue", "AverageValue", "StandardDeviation", "MedianValue", "P10Value", "P25Value", "P75Value", "P90Value")
    if (prefix == "") names <- paste0(tolower(substring(names, 1, 1)), substring(names, 2))
    out <- as.data.frame(lapply(names, function(x) rep(1.5, n)))
    colnames(out) <- paste0(prefix, names)
    out
  }

  andromeda <- Andromeda::andromeda()
  andromeda$targetCovariates <- data.frame(
    covariateId = 1:3, sumValue = c(4, 0, 15), averageValue = c(0.1, 0, 0.5)
  )
  andromeda$riskFactorCovariates <- data.frame(
    covariateId = 1:3, caseSumValue = c(4, 0, 15), caseAverageValue = c(0.1, 0, 0.5),
    nonCaseSumValue = c(15, 4, 0), nonCaseAverageValue = c(0.5, 0.1, 0)
  )
  andromeda$caseSeriesCovariates <- data.frame(
    covariateId = 1:3, beforeSumValue = c(4, 0, 15), beforeAverageValue = c(0.1, 0, 0.5),
    duringSumValue = c(15, 4, 0), duringAverageValue = c(0.5, 0.1, 0),
    afterSumValue = c(0, 15, 4), afterAverageValue = c(0, 0.5, 0.1)
  )
  andromeda$targetCovariatesContinuous <- cbind(
    data.frame(covariateId = 1:3, countValue = c(4, 0, 15)), stats("", 3)
  )
  andromeda$riskFactorCovariatesContinuous <- cbind(
    data.frame(covariateId = 1:3, caseCountValue = c(4, 0, 15), nonCaseCountValue = c(15, 4, 0)),
    stats("case", 3), stats("nonCase", 3)
  )
  andromeda$caseSeriesCovariatesContinuous <- cbind(
    data.frame(covariateId = 1:3, beforeCountValue = c(4, 0, 15), duringCountValue = c(15, 4, 0), afterCountValue = c(0, 15, 4)),
    stats("before", 3), stats("during", 3), stats("after", 3)
  )
  andromeda$timeToEvent <- data.frame(timeScale = "d", numEvents = c(4, 0, 15))
  andromeda$dechallengeRechallenge <- data.frame(
    numExposureEras = c(4, 15), numPersonsExposed = c(15, 15), numCases = c(15, 15),
    dechallengeAttempt = c(4, 15), dechallengeFail = c(15, 4), dechallengeSuccess = c(15, 15),
    rechallengeAttempt = c(15, 15), rechallengeFail = c(15, 15), rechallengeSuccess = c(15, 15),
    pctDechallengeAttempt = 0.5, pctDechallengeFail = 0.5, pctDechallengeSuccess = 0.5,
    pctRechallengeAttempt = 0.5, pctRechallengeFail = 0.5, pctRechallengeSuccess = 0.5
  )
  Andromeda::saveAndromeda(andromeda, file.path(executionPath, "job_1", "result"))
  Andromeda::close(andromeda)

  tables <- c(
    "targetCovariates", "riskFactorCovariates", "caseSeriesCovariates",
    "targetCovariatesContinuous", "riskFactorCovariatesContinuous",
    "caseSeriesCovariatesContinuous", "timeToEvent", "dechallengeRechallenge"
  )
  exportAndromedaSubfilesToCsv(
    executionPath = executionPath, outputFolder = outputPath,
    csvFilePrefix = "", minCellCount = 10, tablesToExport = tables
  )
  read <- function(name) read.csv(file.path(outputPath, paste0(SqlRender::camelCaseToSnakeCase(name), ".csv")))

  # sums below the minimum, including zero, are censored
  x <- read("targetCovariates")
  testthat::expect_equal(x$sum_value, c(-10, -10, 15))
  testthat::expect_equal(is.na(x$average_value), c(TRUE, TRUE, FALSE))

  # zero is kept
  x <- read("riskFactorCovariates")
  testthat::expect_equal(x$case_sum_value, c(-10, 0, 15))
  testthat::expect_equal(is.na(x$case_average_value), c(TRUE, FALSE, FALSE))
  testthat::expect_equal(x$non_case_sum_value, c(15, -10, 0))
  testthat::expect_equal(is.na(x$non_case_average_value), c(FALSE, TRUE, FALSE))

  x <- read("caseSeriesCovariates")
  testthat::expect_equal(x$before_sum_value, c(-10, 0, 15))
  testthat::expect_equal(is.na(x$during_average_value), c(FALSE, TRUE, FALSE))
  testthat::expect_equal(x$after_sum_value, c(0, 15, -10))

  x <- read("targetCovariatesContinuous")
  testthat::expect_equal(x$count_value, c(-10, -10, 15))
  testthat::expect_equal(is.na(x$p_90_value), c(TRUE, TRUE, FALSE))

  x <- read("riskFactorCovariatesContinuous")
  testthat::expect_equal(x$case_count_value, c(-10, 0, 15))
  testthat::expect_equal(is.na(x$case_median_value), c(TRUE, FALSE, FALSE))
  testthat::expect_equal(is.na(x$non_case_median_value), c(FALSE, TRUE, FALSE))

  x <- read("caseSeriesCovariatesContinuous")
  testthat::expect_equal(x$during_count_value, c(15, -10, 0))
  testthat::expect_equal(is.na(x$after_average_value), c(FALSE, FALSE, TRUE))

  x <- read("timeToEvent")
  testthat::expect_equal(x$num_events, c(-10, 0, 15))

  x <- read("dechallengeRechallenge")
  testthat::expect_equal(x$num_exposure_eras, c(-10, 15))
  testthat::expect_equal(x$dechallenge_attempt, c(-10, 15))
  testthat::expect_equal(is.na(x$pct_dechallenge_attempt), c(TRUE, FALSE))
  # fail and success are censored together
  testthat::expect_equal(x$dechallenge_success, c(15, -10))
  testthat::expect_equal(is.na(x$pct_dechallenge_success), c(FALSE, TRUE))
})


test_that("exportAttrition", {

  # create example attrition
  andromeda <- Andromeda::andromeda()
  andromeda$target_attrition <- data.frame(
    characterizationCohortId = c(10,20,30,40, 11,21,31,12,22,32),
    attrOrder = 1:10,
    attrReason = c('Target first in 365 - 365 prior obs',
                   'Target first in 365 - 365 prior obs',
                   'Target first in 365 - 365 prior obs',
                   'Target first in 365 - 365 prior obs',
                   'Cases','Cases','Cases',
                   '3. Has outcome during TAR',
                   '3. Has outcome during TAR',
                   '3. Has outcome during TAR'
                   ),
    nEvents = c(1000,50,400,350,
          50,10,60,
          50,10,60
          ),
    nPeople = c(1000,50,400,350,
                50,10,60,
                50,10,60
    ),
    databaseId = 'db',
    settingId = 'set1'
  )

  # save to temp folder
  saveCharacterizationAndromeda(
    andromeda = andromeda,
    outputFolder = file.path(tempFolderCsv3,'target_attrition')
      )

exportAttrition(
    executionPath = tempFolderCsv3,
    outputFolder = tempFolderCsv3,
    csvFilePrefix = 'c_',
    minCellCount = 0
)

# load attrition
testthat::expect_true(file.exists(file.path(tempFolderCsv3, 'c_target_attrition.csv')))

target_attrition <- utils::read.csv(file.path(tempFolderCsv3, 'c_target_attrition.csv'))
testthat::expect_true(nrow(target_attrition) == 10)
testthat::expect_true(sum(colnames(target_attrition) %in% c('characterization_cohort_id','attr_order', 'attr_reason', 'n_people','n_events', 'database_id', 'setting_id')) == 7)


# now test the minCellCount
exportAttrition(
  executionPath = tempFolderCsv3,
  outputFolder = tempFolderCsv3,
  csvFilePrefix = 'c_',
  minCellCount = 50
)
target_attrition <- utils::read.csv(file.path(tempFolderCsv3, 'c_target_attrition.csv'))
testthat::expect_true(sum(target_attrition$n_people < 50 & target_attrition$n_people != -50) == 0)
testthat::expect_true(sum(colnames(target_attrition) %in% c('characterization_cohort_id','attr_order', 'attr_reason', 'n_people','n_events', 'database_id', 'setting_id')) == 7)


exportAttrition(
  executionPath = tempFolderCsv3,
  outputFolder = tempFolderCsv3,
  csvFilePrefix = 'cccd_',
  minCellCount = 12
)
target_attrition <- utils::read.csv(file.path(tempFolderCsv3, 'cccd_target_attrition.csv'))
testthat::expect_true(sum(target_attrition$n_people < 12 & target_attrition$n_people != -12) == 0)
testthat::expect_true(sum(colnames(target_attrition) %in% c('characterization_cohort_id','attr_order', 'attr_reason', 'n_people','n_events', 'database_id', 'setting_id')) == 7)


# TODO test case_attrition


})
