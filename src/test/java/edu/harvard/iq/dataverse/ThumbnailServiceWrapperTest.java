package edu.harvard.iq.dataverse;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ThumbnailServiceWrapperTest {

    @Test
    void guestThumbnailUsesReleaseStatusForLightweightFiles() {
        ThumbnailServiceWrapper wrapper = new ThumbnailServiceWrapper();
        wrapper.permissionService = mock(PermissionServiceBean.class, RETURNS_DEEP_STUBS);
        wrapper.datasetVersionService = mock(DatasetVersionServiceBean.class);

        Dataset dataset = new Dataset();
        dataset.setId(42L);
        DataFile thumbnail = new DataFile();
        thumbnail.setId(43L);
        thumbnail.setMergeable(false);
        dataset.setThumbnailFile(thumbnail);

        when(wrapper.datasetVersionService.getThumbnailByVersionId(1L)).thenReturn(null);
        assertNull(wrapper.getDatasetCardImageAsUrl(dataset, 1L, true, 48));

        wrapper.resetObjectMaps();
        when(wrapper.datasetVersionService.getThumbnailByVersionId(1L)).thenReturn(43L);
        assertTrue(wrapper.getDatasetCardImageAsUrl(dataset, 1L, true, 48)
                .endsWith("/api/datasets/42/logo"));
    }
}
