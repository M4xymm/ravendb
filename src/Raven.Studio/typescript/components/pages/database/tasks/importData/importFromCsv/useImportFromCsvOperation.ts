import { useState } from "react";
import { useAppSelector } from "components/store";
import { databaseSelectors } from "components/common/shell/databaseSliceSelectors";
import { useServices } from "components/hooks/useServices";
import { useEventsCollector } from "components/hooks/useEventsCollector";
import { useIsMounted } from "components/hooks/useIsMounted";
import messagePublisher from "common/messagePublisher";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import { useImportOperationMonitor } from "components/pages/database/tasks/importData/shared/useImportOperationMonitor";
import { ImportFromCsvFormData } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";
import {
    hasCollectionColumn,
    readCsvSample,
    toCsvImportOptionsDto,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";

const UPLOAD_COMPLETE_HIDE_DELAY_MS = 700;

export function useImportFromCsvOperation() {
    const t = useStudioTranslation("importData");
    const databaseName = useAppSelector(databaseSelectors.activeDatabaseName);
    const { tasksService } = useServices();
    const { reportEvent } = useEventsCollector();
    const isMounted = useIsMounted();

    const [uploadPercent, setUploadPercent] = useState<number | null>(null);
    const [isCollectionFromFile, setIsCollectionFromFile] = useState(false);
    const { operationState, isResultModalOpen, closeResultModal, monitorOperation, markFaultedWhenNoProgress } =
        useImportOperationMonitor();

    const isUploading = uploadPercent != null;

    const startImport = async ({ source, csvOptions }: ImportFromCsvFormData) => {
        reportEvent("csv", "import");

        let operationId: number;
        try {
            operationId = await tasksService.getNextOperationId(databaseName);
        } catch (error) {
            messagePublisher.reportError(
                t("importFile.nextTaskIdError"),
                error?.responseText ?? String(error),
                error?.statusText
            );
            return;
        }

        const sample = await readCsvSample(source.file).catch((): string => "");
        setIsCollectionFromFile(
            hasCollectionColumn(sample, csvOptions.isAllowComments ? csvOptions.commentCharacter.trim() : null)
        );

        monitorOperation(databaseName, operationId);
        setUploadPercent(0);

        try {
            await tasksService.importCollectionFromCsv(
                databaseName,
                operationId,
                source.file,
                source.collectionName.trim(),
                toCsvImportOptionsDto(csvOptions),
                (percent) => {
                    if (!isMounted()) {
                        return;
                    }
                    setUploadPercent(Math.round(percent));
                    // the request stays open until the server-side import finishes
                    if (percent === 100) {
                        setTimeout(() => {
                            if (isMounted()) {
                                setUploadPercent(null);
                            }
                        }, UPLOAD_COMPLETE_HIDE_DELAY_MS);
                    }
                }
            );
        } catch {
            // when the upload fails before the server registers progress, monitorOperation never settles
            markFaultedWhenNoProgress();
        } finally {
            if (isMounted()) {
                setUploadPercent(null);
            }
        }
    };

    return {
        startImport,
        uploadPercent,
        isUploading,
        isCollectionFromFile,
        operationState,
        isResultModalOpen,
        closeResultModal,
    };
}
